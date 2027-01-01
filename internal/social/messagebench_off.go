//go:build !messagebench

package social

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

// Inline away the hooks and omit even the deferred close in normal builds.
const messageBenchEnabled = false

type messageBench struct{}
type messageTrace struct{}
type messageBenchPage struct{}

func startMessageBench(string) *messageBench                          { return nil }
func (*messageBench) stop()                                           {}
func (*messageBench) fetched(*kafka.Message) *messageTrace            { return nil }
func (*messageTrace) startHandle(ctx context.Context) context.Context { return ctx }
func (*messageTrace) endHandle(error)                                 {}
func (*messageTrace) startCommit()                                    {}
func (*messageTrace) endCommit(error)                                 {}
func startMessageBenchPage(context.Context, uint64) messageBenchPage  { return messageBenchPage{} }
func (messageBenchPage) sqlDone()                                     {}
func (messageBenchPage) startCache()                                  {}
func (messageBenchPage) finish([]uint64, bool, error)                 {}

type messageFanoutBench struct{}

func startMessageFanoutBench(int, bool) *messageFanoutBench    { return nil }
func (*messageFanoutBench) stop()                              {}
func (*messageFanoutBench) page(messageFanoutPage, error)      {}
func traceMessageFanoutReady(context.Context, string)          {}
func traceMessageFanoutEnqueue(context.Context, string, error) {}

type messageCacheTrace struct{}

func (*messageFanoutPage) recordInvalidation([]redis.Cmder, error)                         {}
func (*messageFanoutPage) inspectInvalidation(context.Context, *Service, []uint64, uint64) {}

func (*messageBench) fetchedAt(*kafka.Message, time.Time) *messageTrace            { return nil }
func traceMessageGroup([]fetchedMessage, time.Time, *fetchedMessage)               {}
func (messageBenchPage) groupCommitted(time.Time, time.Time, time.Time, time.Time) {}
