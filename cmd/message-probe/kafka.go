package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol/listoffsets"
)

const (
	messageTopic   = "hmdp.social.messages.v1"
	messageGroup   = "hmdp-social-messages-v1"
	sampleInterval = time.Second
)

type partitionSample struct {
	Partition     int    `json:"partition"`
	Owner         string `json:"owner"`
	State         string `json:"state"`
	Committed     *int64 `json:"committed"`
	First         *int64 `json:"first"`
	End           *int64 `json:"end"`
	Lag           *int64 `json:"lag"`
	OldestOffset  *int64 `json:"oldestOffset"`
	OldestKafkaNs *int64 `json:"oldestKafkaNs"`
	OldestAgeNs   *int64 `json:"oldestAgeNs"`
	Error         string `json:"error,omitempty"`
}

type kafkaSample struct {
	StartedNs  int64              `json:"startedNs"`
	FinishedNs int64              `json:"finishedNs"`
	ElapsedNs  int64              `json:"elapsedNs"`
	GroupState string             `json:"groupState"`
	Members    []string           `json:"members"`
	Partitions [3]partitionSample `json:"partitions"`
	Final      bool               `json:"final"`
	Error      string             `json:"error,omitempty"`
}

func (s *kafkaSample) assignment(group kafka.DescribeGroupsResponseGroup) error {
	s.GroupState = group.GroupState
	if group.Error != nil {
		return group.Error
	}
	if group.GroupID != messageGroup {
		return errors.New("unexpected group")
	}
	for _, m := range group.Members {
		s.Members = append(s.Members, m.MemberID)
		for _, t := range m.MemberAssignments.Topics {
			if t.Topic != messageTopic {
				continue
			}
			for _, id := range t.Partitions {
				if id < 0 || id >= len(s.Partitions) || s.Partitions[id].Owner != "" {
					return fmt.Errorf("invalid or duplicate assignment for partition %d", id)
				}
				s.Partitions[id].Owner = m.MemberID
			}
		}
	}
	slices.Sort(s.Members)
	if s.GroupState != "Stable" {
		return fmt.Errorf("group state %q", s.GroupState)
	}
	for _, p := range s.Partitions {
		if p.Owner == "" {
			return fmt.Errorf("unassigned partition %d", p.Partition)
		}
	}
	return nil
}

// The high-level ListOffsets method initializes requested offsets to zero.
// Inspect actual replies so a missing endpoint can't become a false zero lag.
// kafka-go's transport splits requests and tags each reply with its requested
// timestamp (FirstOffset or LastOffset) when merging the results.
func offsets(ctx context.Context, client *kafka.Client, name, group string, partitions []partitionSample) error {
	ids := make([]int, len(partitions))
	for i := range ids {
		ids[i] = i
	}
	commits, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		GroupID: group, Topics: map[string][]int{name: ids},
	})
	if err != nil {
		return err
	}
	if commits.Error != nil {
		return commits.Error
	}
	if len(commits.Topics) > 1 {
		return errors.New("unexpected commit topic")
	}
	for _, v := range commits.Topics[name] {
		if v.Partition < 0 || v.Partition >= len(partitions) {
			return errors.New("unexpected commit partition")
		}
		p := &partitions[v.Partition]
		if v.Error != nil {
			p.Error = v.Error.Error()
			continue
		}
		if p.Committed != nil {
			return errors.New("duplicate commit partition")
		}
		p.Committed = &v.CommittedOffset
	}

	topic := listoffsets.RequestTopic{Topic: name}
	for i := range partitions {
		for _, ts := range []int64{kafka.FirstOffset, kafka.LastOffset} {
			topic.Partitions = append(topic.Partitions, listoffsets.RequestPartition{
				Partition: int32(i), Timestamp: ts, CurrentLeaderEpoch: -1,
			})
		}
	}
	raw, err := client.Transport.RoundTrip(ctx, client.Addr, &listoffsets.Request{ReplicaID: -1, Topics: []listoffsets.RequestTopic{topic}})
	if err != nil {
		return err
	}
	for _, t := range raw.(*listoffsets.Response).Topics {
		if t.Topic != name {
			return errors.New("unexpected bounds topic")
		}
		for _, v := range t.Partitions {
			if v.Partition < 0 || int(v.Partition) >= len(partitions) {
				return errors.New("unexpected bounds partition")
			}
			p := &partitions[v.Partition]
			if v.ErrorCode != 0 {
				p.Error = kafka.Error(v.ErrorCode).Error()
				continue
			}
			switch {
			case v.Timestamp == kafka.FirstOffset && p.First == nil:
				p.First = &v.Offset
			case v.Timestamp == kafka.LastOffset && p.End == nil:
				p.End = &v.Offset
			default:
				p.Error = "unexpected or duplicate offset bound"
			}
		}
	}
	return nil
}

func (p *partitionSample) classify(previous partitionSample) {
	p.State = "unknown"
	if p.Error != "" {
		return
	}
	if p.Committed == nil || p.First == nil || p.End == nil {
		p.Error = "missing offset"
		return
	}
	first, end, next := *p.First, *p.End, *p.Committed
	switch {
	case first < 0 || end < first || next < -1 || next > end:
		p.Error = "invalid offset range"
		return
	case next >= 0 && next < first:
		p.State, p.Error = "lost", "commit below log start"
		return
	case previous.Committed != nil && next < *previous.Committed ||
		previous.First != nil && first < *previous.First || previous.End != nil && end < *previous.End:
		p.Error = "offset regression"
		return
	}
	// Workers start at the earliest available record on an uncommitted partition.
	next = max(next, first)
	p.Lag = new(end - next)
	switch {
	case first == end:
		p.State = "empty"
	case next == end:
		p.State = "caught_up"
	default:
		p.State = "pending"
		if *p.Committed == -1 {
			p.State = "uncommitted"
		}
		p.OldestOffset = &next
	}
}

// Plain fetch at a specific offset never joins the worker group. Kafka can
// return an earlier batch, including records preceding the requested offset.
func (p *partitionSample) fetch(ctx context.Context, client *kafka.Client, topic string, offset int64) (*kafka.FetchResponse, error) {
	res, err := client.Fetch(ctx, &kafka.FetchRequest{
		Topic: topic, Partition: p.Partition, Offset: offset, MaxWait: 50 * time.Millisecond, MinBytes: 1, MaxBytes: 4096,
	})
	if err != nil {
		return nil, err
	}
	if res.Error != nil {
		return nil, res.Error
	}
	if res.Topic != topic || res.Partition != p.Partition {
		return nil, errors.New("unexpected fetched partition")
	}
	if res.LogStartOffset > offset {
		return nil, kafka.OffsetOutOfRange
	}
	if res.HighWatermark < *p.End {
		return nil, errors.New("high watermark regressed")
	}
	return res, nil
}

func (p *partitionSample) oldest(ctx context.Context, client *kafka.Client, topic string) error {
	offset := *p.OldestOffset
	res, err := p.fetch(ctx, client, topic, offset)
	if err != nil {
		return err
	}
	for {
		r, err := res.Records.ReadRecord()
		if errors.Is(err, io.EOF) {
			return errors.New("missing first uncommitted record")
		}
		if err != nil {
			return err
		}
		if r.Key != nil {
			r.Key.Close()
		}
		if r.Value != nil {
			r.Value.Close()
		}
		if r.Offset < offset {
			continue
		}
		if r.Offset > offset {
			return kafka.OffsetOutOfRange
		}
		if r.Time.IsZero() || r.Time.UnixMilli() <= 0 {
			return errors.New("missing Kafka timestamp")
		}
		p.OldestKafkaNs = new(r.Time.UnixNano())
		return nil
	}
}

func sampleKafka(client *kafka.Client, previous kafkaSample, final bool) kafkaSample {
	start := time.Now()
	s := kafkaSample{StartedNs: start.UnixNano(), Final: final}
	for i := range s.Partitions {
		s.Partitions[i] = partitionSample{Partition: i, State: "unknown"}
	}
	ctx, cancel := context.WithTimeout(context.Background(), sampleInterval)
	defer cancel()
	groups, err := client.DescribeGroups(ctx, &kafka.DescribeGroupsRequest{GroupIDs: []string{messageGroup}})
	if err == nil {
		if len(groups.Groups) != 1 {
			err = errors.New("missing group description")
		} else {
			err = s.assignment(groups.Groups[0])
		}
	}
	if err == nil && previous.GroupState == "Stable" {
		for i, p := range s.Partitions {
			if previous.Partitions[i].Owner != p.Owner || !slices.Equal(previous.Members, s.Members) {
				err = errors.New("consumer assignment changed")
				break
			}
		}
	}
	if offsetErr := offsets(ctx, client, messageTopic, messageGroup, s.Partitions[:]); offsetErr != nil {
		err = errors.Join(err, offsetErr)
	} else {
		for i := range s.Partitions {
			p := &s.Partitions[i]
			p.classify(previous.Partitions[i])
			if p.OldestOffset != nil {
				if e := p.oldest(ctx, client, messageTopic); e != nil {
					p.State, p.Error = "unknown", e.Error()
					if errors.Is(e, kafka.OffsetOutOfRange) {
						p.State = "lost"
					}
				}
			}
		}
	}
	finish := time.Now()
	s.FinishedNs, s.ElapsedNs = finish.UnixNano(), finish.Sub(start).Nanoseconds()
	if s.StartedNs < previous.FinishedNs || s.FinishedNs < s.StartedNs {
		err = errors.Join(err, errors.New("sample clock moved backwards"))
	}
	if s.ElapsedNs > int64(sampleInterval) {
		err = errors.Join(err, errors.New("sample timeout"))
	}
	for i := range s.Partitions {
		p := &s.Partitions[i]
		if p.OldestKafkaNs != nil {
			if *p.OldestKafkaNs > s.FinishedNs {
				p.State, p.Error = "unknown", "Kafka timestamp in the future"
			} else {
				p.OldestAgeNs = new(s.FinishedNs - *p.OldestKafkaNs)
			}
		}
		if p.Error != "" {
			err = errors.Join(err, fmt.Errorf("partition %d: %s", i, p.Error))
		}
	}
	if err != nil {
		s.Error = err.Error()
	}
	return s
}

func fixtureTransport(address string) *kafka.Transport {
	// Restrict discovered broker and coordinator addresses as well as bootstrap.
	return &kafka.Transport{ClientID: "message-probe", MetadataTopics: []string{messageTopic},
		DialTimeout: sampleInterval, Dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr != address || network != "tcp" {
				return nil, errors.New("refusing non-fixture broker")
			}
			return (&net.Dialer{}).DialContext(ctx, "tcp4", address)
		},
	}
}

func (c config) matchesBroker(properties []byte, address string) bool {
	// stage7-local.sh writes its Java log path with JSON Unicode escapes.
	var advertised, data string
	for line := range strings.SplitSeq(string(properties), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		switch key {
		case "advertised.listeners":
			advertised = value
		case "log.dirs":
			if err := json.Unmarshal([]byte(`"`+value+`"`), &data); err != nil {
				return false
			}
		}
	}
	return advertised == "PLAINTEXT://"+address && filepath.Clean(data) == filepath.Join(c.dir, "source/kafka")
}

// Keep full Kafka member IDs, including whitespace in the client ID.
// Output is all-or-nothing and sorted by partition for the harness's cmp.
func (s kafkaSample) owners(workers int) (string, error) {
	if s.Error != "" || s.GroupState != "Stable" || len(s.Members) != workers {
		return "", errors.New("Kafka group is not stable or has unexpected membership")
	}
	var out strings.Builder
	seen := make(map[string]bool)
	for id, p := range s.Partitions {
		if p.Partition != id || p.Error != "" || p.Lag == nil || *p.Lag != 0 || (p.State != "empty" && p.State != "caught_up") ||
			p.Owner == "" || strings.ContainsAny(p.Owner, "\r\n") || !slices.Contains(s.Members, p.Owner) {
			return "", fmt.Errorf("partition %d not assigned or not drained", id)
		}
		seen[p.Owner] = true
		fmt.Fprintf(&out, "%d %s\n", id, p.Owner)
	}
	if len(seen) != workers {
		return "", errors.New("one or more Kafka members own no partition")
	}
	return out.String(), nil
}

func (c config) observeKafka(workers int) error {
	address := fmt.Sprintf("127.0.0.1:%d", c.Port+3)
	properties, err := os.ReadFile(filepath.Join(c.dir, "kafka.properties"))
	if err != nil {
		return err
	}
	if os.Getenv("KAFKA_BROKERS") != address || !c.matchesBroker(properties, address) {
		return errors.New("expected the stage7 loopback Kafka broker")
	}
	t := fixtureTransport(address)
	defer t.CloseIdleConnections()
	client := &kafka.Client{Addr: kafka.TCP(address), Transport: t, Timeout: sampleInterval}
	if workers > 0 {
		sample := sampleKafka(client, kafkaSample{}, false)
		if err := json.NewEncoder(os.Stderr).Encode(sample); err != nil {
			return err
		}
		owners, err := sample.owners(workers)
		if err != nil {
			return err
		}
		_, err = io.WriteString(os.Stdout, owners)
		return err
	}
	f, err := c.output("kafka.jsonl")
	if err != nil {
		return err
	}
	defer f.Close()
	stop, release := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer release()
	enc := json.NewEncoder(f)
	timer := time.NewTicker(sampleInterval)
	defer timer.Stop()
	// Include warmup and drain. A failed harness must not leave a sampler behind.
	start := time.Now()
	if c.startNS > 0 {
		start = time.Unix(0, c.startNS)
	}
	deadline := time.NewTimer(time.Until(start.Add(time.Duration(c.Seconds+300) * time.Second)))
	defer deadline.Stop()
	var previous kafkaSample
	bad := 0
	final := false
	for {
		s := sampleKafka(client, previous, final)
		if s.Error != "" {
			bad++
		}
		if err := enc.Encode(s); err != nil {
			return err
		}
		if final {
			if err := f.Sync(); err != nil {
				return err
			}
			if bad > 0 {
				return fmt.Errorf("%d invalid Kafka samples, see probe-kafka.jsonl", bad)
			}
			return nil
		}
		previous = s
		select {
		case <-timer.C:
		case <-stop.Done():
			final = true
		case <-deadline.C:
			return errors.New("Kafka observer exceeded drain deadline")
		}
	}
}
