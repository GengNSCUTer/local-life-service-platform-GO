package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	blogTopic = "hmdp.social.blog-published.v1"
	blogGroup = "hmdp-social-notifications-v1"
)

type streamSample struct {
	Topic      string            `json:"topic"`
	Group      string            `json:"group"`
	GroupState string            `json:"groupState"`
	Hosts      map[string]string `json:"hosts"` // member ID -> broker-observed client address
	Partitions []partitionSample `json:"partitions"`
	Digests    [][]string        `json:"digests,omitempty"`
	Error      string            `json:"error,omitempty"`
}

func (s *streamSample) describe(ctx context.Context, client *kafka.Client) error {
	reply, err := client.DescribeGroups(ctx, &kafka.DescribeGroupsRequest{GroupIDs: []string{s.Group}})
	if err != nil {
		return err
	}
	if len(reply.Groups) != 1 || reply.Groups[0].GroupID != s.Group {
		return errors.New("missing group")
	}
	g := reply.Groups[0]
	s.GroupState = g.GroupState
	if g.Error != nil {
		return g.Error
	}
	if g.GroupState != "Stable" {
		return fmt.Errorf("group state %q", g.GroupState)
	}
	s.Hosts = make(map[string]string)
	for _, m := range g.Members {
		if m.MemberID == "" || m.ClientHost == "" || s.Hosts[m.MemberID] != "" {
			return errors.New("invalid member")
		}
		s.Hosts[m.MemberID] = m.ClientHost
		for _, t := range m.MemberAssignments.Topics {
			if t.Topic != s.Topic {
				return errors.New("unexpected assignment topic")
			}
			for _, id := range t.Partitions {
				if id < 0 || id >= len(s.Partitions) || s.Partitions[id].Owner != "" {
					return errors.New("invalid or duplicate partition assignment")
				}
				s.Partitions[id].Owner = m.MemberID
			}
		}
	}
	for _, p := range s.Partitions {
		if p.Owner == "" {
			return errors.New("missing partition assignment")
		}
	}
	return nil
}

func (s *streamSample) sample(ctx context.Context, client *kafka.Client, digests bool) error {
	meta, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{s.Topic}})
	if err != nil {
		return err
	}
	if len(meta.Topics) != 1 || meta.Topics[0].Name != s.Topic || len(meta.Topics[0].Partitions) == 0 {
		return errors.New("missing topic metadata")
	}
	t := meta.Topics[0]
	if t.Error != nil {
		return t.Error
	}
	s.Partitions = make([]partitionSample, len(t.Partitions))
	for _, p := range t.Partitions {
		if p.Error != nil || p.Leader.Host == "" || p.ID < 0 || p.ID >= len(t.Partitions) || s.Partitions[p.ID].State != "" {
			return errors.New("invalid partition metadata")
		}
		s.Partitions[p.ID] = partitionSample{Partition: p.ID, State: "unknown"}
	}
	if err := s.describe(ctx, client); err != nil {
		return err
	}
	if err := offsets(ctx, client, s.Topic, s.Group, s.Partitions); err != nil {
		return err
	}
	if digests {
		s.Digests = make([][]string, len(s.Partitions))
	}
	budget := int64(256)
	for i := range s.Partitions {
		p := &s.Partitions[i]
		p.classify(partitionSample{})
		// Unlike the P7 fixture we cannot assume a starting position for a missing commit.
		if p.Error == "" && *p.Committed == -1 {
			p.State, p.Error, p.Lag, p.OldestOffset = "unknown", "uncommitted", nil, nil
		}
		if p.OldestOffset == nil {
			continue
		}
		if err := p.oldest(ctx, client, s.Topic); err != nil {
			p.State, p.Error, p.Lag = "unknown", err.Error(), nil
			continue
		}
		if digests {
			budget -= *p.Lag
			if budget < 0 {
				return errors.New("more than 256 pending messages")
			}
			s.Digests[i], err = pendingDigests(ctx, client, p)
			if err != nil {
				return err
			}
		}
	}
	after := streamSample{Topic: s.Topic, Group: s.Group, Partitions: make([]partitionSample, len(s.Partitions))}
	if err := after.describe(ctx, client); err != nil {
		return err
	}
	if !maps.Equal(s.Hosts, after.Hosts) || !slices.EqualFunc(s.Partitions, after.Partitions, func(a, b partitionSample) bool { return a.Owner == b.Owner }) {
		return errors.New("consumer assignment changed")
	}
	return ctx.Err()
}

// Optional evidence for a bounded synthetic run. Never print message bodies or keys.
// Each partition's list starts at the observed commit and must cover every offset.
func pendingDigests(ctx context.Context, client *kafka.Client, p *partitionSample) ([]string, error) {
	var sums []string
	for next := *p.Committed; next < *p.End; {
		res, err := p.fetch(ctx, client, messageTopic, next)
		if err != nil {
			return nil, err
		}
		start := next
		for next < *p.End {
			r, err := res.Records.ReadRecord()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, err
			}
			if r.Key == nil || r.Value == nil {
				return nil, errors.New("missing message key or value")
			}
			h := sha256.New()
			_, keyErr := io.Copy(h, r.Key)
			h.Write([]byte{0})
			_, valErr := io.Copy(h, r.Value)
			if err := errors.Join(keyErr, valErr, r.Key.Close(), r.Value.Close()); err != nil {
				return nil, err
			}
			if r.Offset < start {
				continue
			}
			if r.Offset != next {
				return nil, errors.New("non-contiguous message offsets")
			}
			sums = append(sums, fmt.Sprintf("%x", h.Sum(nil)))
			next++
		}
		if next == start {
			return nil, errors.New("missing pending message")
		}
	}
	return sums, nil
}

func (s *streamSample) finish(start, finish int64, err error) {
	if finish < start {
		err = errors.New("clock moved backwards")
	}
	if err != nil {
		s.Error, s.Digests = err.Error(), nil
	}
	for i := range s.Partitions {
		p := &s.Partitions[i]
		if err != nil {
			p.State, p.Lag = "unknown", nil
		} else if p.OldestKafkaNs != nil {
			if *p.OldestKafkaNs > finish {
				p.State, p.Error, p.Lag = "unknown", "Kafka timestamp in the future", nil
			} else {
				p.OldestAgeNs = new(finish - *p.OldestKafkaNs)
			}
		}
	}
}

func backlog(args []string) error {
	fs := flag.NewFlagSet("backlog", flag.ContinueOnError)
	addr := fs.String("broker", "", "single isolated broker, 127.0.0.1:port or kafka.<namespace>.svc.cluster.local:9092")
	digests := fs.Bool("digests", false, "hash pending message keys and values for a synthetic run, at most 256 offsets")
	if err := fs.Parse(args); err != nil {
		return err
	}
	host, port, err := net.SplitHostPort(*addr)
	n, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || fs.NArg() != 0 || !(host == "127.0.0.1" && portErr == nil && n >= 1024 ||
		regexp.MustCompile(`^kafka\.[a-z0-9][-a-z0-9]*\.svc\.cluster\.local$`).MatchString(host) && port == "9092") {
		return errors.New("expected -broker for an isolated Kafka fixture")
	}
	t := fixtureTransport(*addr)
	t.MetadataTopics = []string{blogTopic, messageTopic}
	defer t.CloseIdleConnections()
	client := &kafka.Client{Addr: kafka.TCP(*addr), Transport: t, Timeout: 3 * time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	report := struct {
		StartedNs  int64          `json:"startedNs"`
		FinishedNs int64          `json:"finishedNs"`
		Streams    []streamSample `json:"streams"`
	}{StartedNs: time.Now().UnixNano(), Streams: []streamSample{{Topic: blogTopic, Group: blogGroup}, {Topic: messageTopic, Group: messageGroup}}}
	errs := make([]error, len(report.Streams))
	for i := range report.Streams {
		s := &report.Streams[i]
		errs[i] = s.sample(ctx, client, *digests && s.Topic == messageTopic)
	}
	report.FinishedNs = time.Now().UnixNano()
	var failed bool
	for i := range report.Streams {
		s := &report.Streams[i]
		s.finish(report.StartedNs, report.FinishedNs, errs[i])
		failed = failed || s.Error != ""
		for _, p := range s.Partitions {
			failed = failed || p.Error != "" && p.Error != "uncommitted"
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		return err
	}
	if failed {
		return errors.New("incomplete Kafka observation")
	}
	return nil
}
