package main

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/describegroups"
	"github.com/segmentio/kafka-go/protocol/fetch"
	"github.com/segmentio/kafka-go/protocol/listoffsets"
	"github.com/segmentio/kafka-go/protocol/offsetfetch"
)

func TestPartitionStates(t *testing.T) {
	for _, tc := range []struct {
		commit, first, end int64
		state              string
		lag                int64
	}{
		{-1, 0, 0, "empty", 0},
		{8, 0, 8, "caught_up", 0},
		{-1, 3, 8, "uncommitted", 5},
		{4, 3, 8, "pending", 4},
		{2, 3, 8, "lost", -1},
		{5, 6, 4, "unknown", -1},
		{9, 0, 8, "unknown", -1},
		{-2, 0, 8, "unknown", -1},
	} {
		p := partitionSample{Committed: &tc.commit, First: &tc.first, End: &tc.end}
		p.classify(partitionSample{})
		if p.State != tc.state || (p.Error != "") != (tc.lag < 0) || (p.Lag == nil) != (tc.lag < 0) ||
			(p.Lag != nil && *p.Lag != tc.lag) || (p.OldestOffset != nil) != (tc.lag > 0) {
			t.Errorf("for %+v got %+v", tc, p)
		}
	}
	p := partitionSample{Committed: new(int64(4)), First: new(int64(0)), End: new(int64(9))}
	p.classify(partitionSample{Committed: new(int64(5))})
	if p.State != "unknown" || p.Error == "" || p.Lag != nil {
		t.Fatalf("accepted regression %+v", p)
	}
}

type kafkaStub struct {
	t        *testing.T
	fault    string
	observed time.Time
	step     int
}

func (m *kafkaStub) RoundTrip(ctx context.Context, _ net.Addr, req kafka.Request) (kafka.Response, error) {
	if _, ok := ctx.Deadline(); !ok {
		m.t.Fatal("no sample deadline")
	}
	m.step++
	switch r := req.(type) {
	case *describegroups.Request:
		if m.step != 1 || len(r.Groups) != 1 || r.Groups[0] != messageGroup {
			m.t.Fatal("unexpected group request")
		}
		g := describegroups.ResponseGroup{GroupID: messageGroup, GroupState: "Stable"}
		if m.fault == "rebalance" {
			g.GroupState = "PreparingRebalance"
		}
		// Version zero consumer assignment, one topic and three partitions.
		data := append([]byte{0, 0, 0, 0, 0, 1, 0, byte(len(messageTopic))}, messageTopic...)
		data = append(data, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0)
		g.Members = []describegroups.ResponseGroupMember{{MemberID: "owner", MemberAssignment: data}}
		return &describegroups.Response{Groups: []describegroups.ResponseGroup{g}}, nil
	case *offsetfetch.Request:
		if m.step != 2 || r.GroupID != messageGroup {
			m.t.Fatal("expected committed offsets before log end")
		}
		if m.fault == "timeout" {
			return nil, context.DeadlineExceeded
		}
		topic := offsetfetch.ResponseTopic{Name: messageTopic, Partitions: []offsetfetch.ResponsePartition{
			{PartitionIndex: 0, CommittedOffset: 2}, {PartitionIndex: 1, CommittedOffset: 3}, {PartitionIndex: 2, CommittedOffset: -1},
		}}
		return &offsetfetch.Response{Topics: []offsetfetch.ResponseTopic{topic}}, nil
	case *listoffsets.Request:
		if m.step != 3 || len(r.Topics) != 1 || len(r.Topics[0].Partitions) != 6 {
			m.t.Fatal("unexpected bounds request")
		}
		topic := listoffsets.ResponseTopic{Topic: messageTopic}
		for _, p := range r.Topics[0].Partitions {
			if m.fault == "missing" && p.Partition == 2 && p.Timestamp == kafka.LastOffset {
				continue
			}
			v := listoffsets.ResponsePartition{Partition: p.Partition, Timestamp: p.Timestamp}
			if p.Timestamp == kafka.LastOffset && p.Partition != 2 {
				v.Offset = 3
			}
			topic.Partitions = append(topic.Partitions, v)
		}
		return &listoffsets.Response{Topics: []listoffsets.ResponseTopic{topic}}, nil
	case *fetch.Request:
		if m.step != 4 || r.Topics[0].Partitions[0].FetchOffset != 2 {
			m.t.Fatal("expected first uncommitted offset")
		}
		offset := int64(2)
		if m.fault == "gap" {
			offset++
		}
		if m.fault == "future" {
			m.observed = time.Now().Add(time.Hour)
		}
		records := kafka.NewRecordReader(kafka.Record{Offset: 1}, kafka.Record{Offset: offset, Time: m.observed})
		p := fetch.ResponsePartition{HighWatermark: 3, RecordSet: protocol.RecordSet{Records: records}}
		return &fetch.Response{Topics: []fetch.ResponseTopic{{Topic: messageTopic, Partitions: []fetch.ResponsePartition{p}}}}, nil
	default:
		m.t.Fatalf("unexpected Kafka operation %T", r)
		return nil, nil
	}
}

func TestKafkaObservation(t *testing.T) {
	for _, fault := range []string{"", "rebalance", "timeout", "missing", "gap", "future", "owner"} {
		t.Run(fault, func(t *testing.T) {
			m := &kafkaStub{t: t, fault: fault, observed: time.Now().Add(-time.Minute)}
			client := &kafka.Client{Transport: m, Addr: kafka.TCP("127.0.0.1:1")}
			var previous kafkaSample
			if fault == "owner" {
				previous.GroupState = "Stable"
				previous.Members = []string{"different"}
			}
			s := sampleKafka(client, previous, true)
			p := s.Partitions[0]
			if (s.Error != "") != (fault != "") || !s.Final || s.StartedNs > s.FinishedNs || s.ElapsedNs < 0 {
				t.Fatalf("%+v", s)
			}
			switch fault {
			case "":
				if p.Owner != "owner" || *p.OldestKafkaNs != m.observed.UnixNano() || *p.OldestAgeNs != s.FinishedNs-m.observed.UnixNano() ||
					*p.OldestOffset != 2 || *p.Lag != 1 || s.Partitions[1].State != "caught_up" || s.Partitions[2].State != "empty" {
					t.Fatalf("%+v", s)
				}
			case "missing":
				if s.Partitions[2].Lag != nil || s.Partitions[2].End != nil {
					t.Fatal("missing offset counted as zero")
				}
			case "timeout":
				if p.Lag != nil || p.Committed != nil || p.OldestAgeNs != nil {
					t.Fatal("timeout recorded as data")
				}
			case "gap", "future":
				if p.OldestAgeNs != nil {
					t.Fatal("invalid age reported")
				}
			}
		})
	}
}

func TestDisallowOtherBrokers(t *testing.T) {
	transport := fixtureTransport("127.0.0.1:29903")
	for _, address := range []string{"127.0.0.1:29904", "localhost:29903", "broker:29903"} {
		if _, err := transport.Dial(t.Context(), "tcp", address); err == nil || err.Error() != "refusing non-fixture broker" {
			t.Fatal(address, err)
		}
	}
}

func TestMatchFixtureKafka(t *testing.T) {
	c := config{dir: "/tmp/测试/stage7-social-hot.abcd12"}
	properties := []byte(`advertised.listeners=PLAINTEXT://127.0.0.1:20003
log.dirs=/tmp/\u6d4b\u8bd5/stage7-social-hot.abcd12/source/kafka
`)
	if !c.matchesBroker(properties, "127.0.0.1:20003") || c.matchesBroker(properties, "127.0.0.1:20004") {
		t.Fatal("unexpected broker match")
	}
	c.dir = "/tmp/other/stage7-social-hot.abcd12"
	if c.matchesBroker(properties, "127.0.0.1:20003") {
		t.Fatal("other fixture accepted")
	}
}

func TestSnapshotMemberIDs(t *testing.T) {
	s := kafkaSample{GroupState: "Stable"}
	for i, suffix := range []string{"a", "b", "c"} {
		member := "worker shared client " + suffix
		s.Members = append(s.Members, member)
		s.Partitions[i] = partitionSample{Partition: i, Owner: member, Lag: new(int64(0)), State: "caught_up"}
	}
	want := "0 worker shared client a\n1 worker shared client b\n2 worker shared client c\n"
	if got, err := s.owners(3); err != nil || got != want {
		t.Fatal(got, err)
	}
	for _, change := range []func(*kafkaSample){
		func(s *kafkaSample) { s.Partitions[1].Lag = new(int64(1)) },
		func(s *kafkaSample) { s.Partitions[0].Lag = nil },
		func(s *kafkaSample) { s.Partitions[2].Owner = s.Members[0] },
		func(s *kafkaSample) { s.GroupState = "PreparingRebalance" },
	} {
		bad := s
		change(&bad)
		if got, err := bad.owners(3); err == nil || got != "" {
			t.Fatal(got, err)
		}
	}
}
