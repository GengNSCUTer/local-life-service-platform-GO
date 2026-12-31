package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/describegroups"
	"github.com/segmentio/kafka-go/protocol/fetch"
	"github.com/segmentio/kafka-go/protocol/listoffsets"
	"github.com/segmentio/kafka-go/protocol/metadata"
	"github.com/segmentio/kafka-go/protocol/offsetfetch"
)

type backlogStub struct {
	t                   *testing.T
	topic, group, fault string
	descriptions        int
}

func (m *backlogStub) RoundTrip(_ context.Context, _ net.Addr, req kafka.Request) (kafka.Response, error) {
	switch r := req.(type) {
	case *metadata.Request:
		if r.AllowAutoTopicCreation || len(r.TopicNames) != 1 || r.TopicNames[0] != m.topic {
			m.t.Fatal("invalid metadata request")
		}
		return &metadata.Response{Brokers: []metadata.ResponseBroker{{NodeID: 1, Host: "broker"}}, Topics: []metadata.ResponseTopic{{Name: m.topic, Partitions: []metadata.ResponsePartition{{PartitionIndex: 1, LeaderID: 1}, {LeaderID: 1}}}}}, nil
	case *describegroups.Request:
		if len(r.Groups) != 1 || r.Groups[0] != m.group {
			m.t.Fatal("wrong group")
		}
		m.descriptions++
		data := append([]byte{0, 0, 0, 0, 0, 1, 0, byte(len(m.topic))}, m.topic...)
		data = append(data, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0)
		g := describegroups.ResponseGroup{GroupID: m.group, GroupState: "Stable",
			Members: []describegroups.ResponseGroupMember{{MemberID: "worker", ClientHost: "/10.244.0.5", MemberAssignment: data}}}
		if m.fault == "rebalance" {
			g.GroupState = "PreparingRebalance"
		}
		if m.fault == "changed" && m.descriptions == 2 {
			g.Members[0].ClientHost = "/10.244.1.9"
		}
		return &describegroups.Response{Groups: []describegroups.ResponseGroup{g}}, nil
	case *offsetfetch.Request:
		if r.GroupID != m.group || r.Topics[0].Name != m.topic || len(r.Topics[0].PartitionIndexes) != 2 {
			m.t.Fatal("wrong offsets request")
		}
		t := offsetfetch.ResponseTopic{Name: m.topic, Partitions: []offsetfetch.ResponsePartition{{CommittedOffset: 2}, {PartitionIndex: 1, CommittedOffset: -1}}}
		if m.fault == "negative" {
			t.Partitions[0].CommittedOffset = 5
		}
		return &offsetfetch.Response{Topics: []offsetfetch.ResponseTopic{t}}, nil
	case *listoffsets.Request:
		t := listoffsets.ResponseTopic{Topic: m.topic}
		for _, q := range r.Topics[0].Partitions {
			p := listoffsets.ResponsePartition{Partition: q.Partition, Timestamp: q.Timestamp}
			if q.Timestamp == kafka.LastOffset && q.Partition == 0 {
				p.Offset = 4
			}
			if q.Timestamp == kafka.LastOffset && q.Partition == 1 && m.fault == "new" {
				p.Offset = 1
			}
			if m.fault == "missing" && q.Partition == 0 {
				continue
			}
			t.Partitions = append(t.Partitions, p)
		}
		return &listoffsets.Response{Topics: []listoffsets.ResponseTopic{t}}, nil
	case *fetch.Request:
		if r.Topics[0].Topic != m.topic || r.Topics[0].Partitions[0].Partition != 0 {
			m.t.Fatal("wrong fetch target")
		}
		offset := r.Topics[0].Partitions[0].FetchOffset
		if m.fault == "gap" && offset == 3 {
			offset++
		}
		record := kafka.Record{Offset: offset, Time: time.Unix(1, 0), Key: kafka.NewBytes([]byte("k")), Value: kafka.NewBytes([]byte("v"))}
		p := fetch.ResponsePartition{HighWatermark: 4, RecordSet: protocol.RecordSet{Records: kafka.NewRecordReader(record)}}
		return &fetch.Response{Topics: []fetch.ResponseTopic{{Topic: m.topic, Partitions: []fetch.ResponsePartition{p}}}}, nil
	default:
		m.t.Fatalf("unexpected operation %T", req)
		return nil, nil
	}
}

func TestBacklog(t *testing.T) {
	for _, fault := range []string{"", "blog", "new", "negative", "missing", "gap", "rebalance", "changed"} {
		t.Run(fault, func(t *testing.T) {
			s := streamSample{Topic: messageTopic, Group: messageGroup}
			if fault == "blog" {
				s.Topic, s.Group = blogTopic, blogGroup
			}
			stub := &backlogStub{t: t, topic: s.Topic, group: s.Group, fault: fault}
			err := s.sample(context.Background(), &kafka.Client{Transport: stub, Addr: kafka.TCP("127.0.0.1:1")}, fault != "blog")
			s.finish(1, 2e9, err)
			p := s.Partitions[0]
			switch fault {
			case "gap", "rebalance", "changed":
				if s.Error == "" || p.State != "unknown" || p.Lag != nil || s.Digests != nil {
					t.Fatalf("%+v", s)
				}
			case "negative", "missing":
				if p.Error == "" || p.Lag != nil || p.State != "unknown" {
					t.Fatalf("%+v", p)
				}
			default:
				if s.Error != "" || s.Hosts[p.Owner] != "/10.244.0.5" || *p.Lag != 2 || *p.OldestAgeNs != 1e9 || stub.descriptions != 2 {
					t.Fatalf("%+v", s)
				}
				if q := s.Partitions[1]; q.State != "unknown" || q.Error != "uncommitted" || q.Lag != nil || q.OldestOffset != nil {
					t.Fatalf("%+v", q)
				}
				if fault != "blog" && (len(s.Digests[0]) != 2 || s.Digests[0][1] != fmt.Sprintf("%x", sha256.Sum256([]byte("k\x00v")))) {
					t.Fatalf("digests %+v", s)
				}
			}
		})
	}
}

func TestBacklogBrokerGuard(t *testing.T) {
	for _, addr := range []string{"", "127.0.0.1:99999", "example.com:9092", "kafka.bad.svc.cluster.local.invalid:9092", "kafka:9092"} {
		if backlog([]string{"-broker", addr}) == nil {
			t.Fatalf("accepted %q", addr)
		}
	}
}
