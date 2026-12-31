//go:build !messagebench

package social

import (
	"context"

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

func startMessageFanoutBench(int) *messageFanoutBench          { return nil }
func (*messageFanoutBench) stop()                              {}
func (*messageFanoutBench) page(messageFanoutPage, error)      {}
func traceMessageFanoutReady(context.Context, string)          {}
func traceMessageFanoutEnqueue(context.Context, string, error) {}
