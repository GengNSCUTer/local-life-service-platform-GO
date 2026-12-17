package social

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestFeedDeltaTrace(t *testing.T) {
	head := feedEvent{30, 1, 12, 8}
	middle := feedEvent{40, 1, 8, 6}
	tail := feedEvent{10, 1, 6, 2}
	for _, tc := range []struct {
		name       string
		push, pull []feedEvent
		want       []uint64
		sources    feedSources
	}{
		{"switch and replay", []feedEvent{tail, head, head}, []feedEvent{middle, tail}, []uint64{30, 40, 10}, feedFromPush | feedFromPull},
		{"ignore newer and old", []feedEvent{{50, 1, 13, 12}, {2, 1, 3, 0}}, []feedEvent{tail, middle, head}, []uint64{30, 40, 10}, feedFromPull},
		{"at boundary", []feedEvent{{30, 1, 12, 4}}, nil, []uint64{30}, feedFromPush},
		{"missing head", []feedEvent{middle, tail}, nil, nil, 0},
		{"missing middle", []feedEvent{head, tail}, nil, nil, 0},
		{"missing tail", []feedEvent{head, middle}, nil, nil, 0},
		{"conflicting id", []feedEvent{head, middle, tail}, []feedEvent{{41, 1, 8, 6}}, nil, 0},
		{"conflicting previous", []feedEvent{head, middle, tail}, []feedEvent{{40, 1, 8, 2}}, nil, 0},
		{"reused id", []feedEvent{head, {30, 1, 8, 2}}, nil, nil, 0},
		{"cycle", []feedEvent{head, {40, 1, 8, 12}}, nil, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain := make(feedChain)
			for _, event := range tc.push {
				chain.add(event, feedFromPush)
			}
			for _, event := range tc.pull {
				chain.add(event, feedFromPull)
			}
			got, sources, ok := chain.trace(12, 4)
			if ok != (tc.want != nil) || sources != tc.sources || !slices.Equal(got, tc.want) {
				t.Fatalf("got ids=%v sources=%d complete=%t", got, sources, ok)
			}
		})
	}
}

type feedDeltaHook struct {
	t     *testing.T
	calls int
}

func (h *feedDeltaHook) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (h *feedDeltaHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (h *feedDeltaHook) ProcessPipelineHook(_ redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.calls++
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 25*time.Millisecond || len(cmds) != 3 {
			h.t.Fatal("unexpected pipeline size or deadline")
		}
		keys := []string{feedPushKey(9), feedPullKey(1), feedPullKey(1 + publicationShards)}
		for i, cmd := range cmds {
			args := cmd.Args()
			if len(args) != 4 || args[0] != "zrevrange" || args[1] != keys[i] || args[2] != int64(0) || args[3] != int64(63) {
				h.t.Fatalf("unexpected command %v", args)
			}
		}
		push := []string{"bad", feedEvent{999, 1, 80, 70}.encode(), feedEvent{998, 1 + 2*publicationShards, 7, 0}.encode()}
		var pull []string
		for rev := uint64(70); rev > 10; rev-- {
			raw := feedEvent{rev, 1, rev, rev - 1}.encode()
			if rev%2 == 0 {
				push = append(push, raw)
			} else {
				pull = append(pull, raw)
			}
		}
		cmds[0].(*redis.StringSliceCmd).SetVal(push)
		cmds[1].(*redis.StringSliceCmd).SetVal(pull)
		cmds[2].(*redis.StringSliceCmd).SetVal([]string{feedEvent{100, 1 + publicationShards, 71, 9}.encode(), feedEvent{997, 1, 70, 69}.encode()})
		return nil
	}
}

func TestFeedDeltaIDs(t *testing.T) {
	client := redis.NewClient(&redis.Options{})
	defer client.Close()
	hook := &feedDeltaHook{t: t}
	client.AddHook(hook)
	s := &Service{notificationCache: client}
	prev := &inboxClock{}
	prev.Revision[1] = 10
	if ids, err := s.feedDeltaIDs(t.Context(), nil, 9, prev, nil); err != nil || len(ids) != 0 || hook.calls != 0 {
		t.Fatal("unchanged feed should skip Redis and SQL")
	}
	ids, err := s.feedDeltaIDs(t.Context(), nil, 9, prev, []feedChange{{1, 70}, {1 + publicationShards, 71}})
	if err != nil || hook.calls != 1 || len(ids) != 51 || ids[0] != 100 {
		t.Fatalf("calls=%d ids=%v err=%v", hook.calls, ids, err)
	}
	for i, id := range ids[1:] {
		if id != 70-uint64(i) {
			t.Fatalf("unexpected window %v", ids)
		}
	}
}
