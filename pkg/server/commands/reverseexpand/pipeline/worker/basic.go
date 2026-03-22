package worker

import (
	"context"
	"iter"
	"sync"
	"sync/atomic"

	"github.com/openfga/openfga/internal/concurrency"
	"github.com/openfga/openfga/internal/containers"
	"github.com/openfga/openfga/internal/seq"
)

var white Color = White
var black Color = Black

// Basic is a worker that passes interpreted results through to its listeners,
// deduplicating output across all senders. It handles both standard (non-cyclical)
// and cyclical edges, coordinating cycle termination through its [Membership]
// when present.
type Basic struct {
	Membership   *Membership
	outputBuffer containers.AtomicMap[string, struct{}]
	color        atomic.Pointer[Color]
	*Core
}

// Broadcast marks the worker as active (color [Black]) and then delegates
// to [Core.Broadcast].
func (w *Basic) Broadcast(ctx context.Context, values iter.Seq[string]) {
	w.color.Store(&black)
	w.Core.Broadcast(ctx, values)
}

// ProcessStandardSender reads messages from the sender at the given index,
// interprets them, deduplicates the results, and broadcasts output to
// listeners. It spawns NumProcs goroutines for parallel interpretation.
func (w *Basic) ProcessStandardSender(ctx context.Context, index int) {
	sender := w.senders[index]
	edge := sender.Key()

	input := make(chan *Message, w.NumProcs)

	var wg sync.WaitGroup

	for range w.NumProcs {
		wg.Add(1)
		go func(ctx context.Context) {
			var err error
			defer wg.Done()
			defer w.error(&err)
			defer concurrency.RecoverFromPanic(&err)

			for ctx.Err() == nil {
				msg, more := <-input
				if !more {
					return
				}
				results := w.Interpreter.Interpret(ctx, edge, msg.Value)
				results = seq.Filter(results, func(obj Item) bool {
					value, err := obj.Object()
					if err != nil {
						w.error(&err)
						return false
					}

					// Deduplicate the interpreted values using the buffer shared by all processors
					// of all senders.
					_, loaded := w.outputBuffer.LoadOrStore(value, struct{}{})
					return !loaded
				})

				output := seq.Transform(results, func(obj Item) string {
					value, _ := obj.Object()
					return value
				})

				w.Broadcast(ctx, output)
				msg.Done()
			}
		}(ctx)
	}

MessageLoop:
	for {
		msg, ok := sender.Recv(ctx)
		if !ok {
			break
		}

		select {
		case input <- msg:
		case <-ctx.Done():
			msg.Done()
			break MessageLoop
		}
	}

	close(input)

	wg.Wait()

	for msg := range input {
		msg.Done()
	}
}

// ProcessCyclicalSender reads messages from the sender at the given index,
// filters out previously seen input values, interprets the remainder, and
// broadcasts deduplicated results. Unlike [Basic.ProcessStandardSender], it
// processes messages sequentially to maintain consistent input deduplication.
func (w *Basic) ProcessCyclicalSender(ctx context.Context, ndx int) {
	sender := w.senders[ndx]
	edge := sender.Key()

	inputBuffer := make(map[string]struct{})

	for {
		msg, ok := sender.Recv(ctx)
		if !ok {
			break
		}

		if ctx.Err() != nil {
			msg.Done()
			continue
		}

		unseen := make([]string, 0, len(msg.Value))
		for _, value := range msg.Value {
			if _, exists := inputBuffer[value]; !exists {
				unseen = append(unseen, value)
			}
		}
		results := w.Interpreter.Interpret(ctx, edge, unseen)

		results = seq.Filter(results, func(obj Item) bool {
			value, err := obj.Object()
			if err != nil {
				w.error(&err)
				return false
			}

			// Deduplicate the interpreted values using the buffer shared by all processors
			// of all senders.
			_, loaded := w.outputBuffer.LoadOrStore(value, struct{}{})
			return !loaded
		})

		output := seq.Transform(results, func(obj Item) string {
			value, _ := obj.Object()
			return value
		})

		w.Broadcast(ctx, output)
		msg.Done()
	}
}

// Execute processes all registered senders concurrently. Standard senders run
// in parallel goroutines. Cyclical senders run in their own goroutines and
// are terminated by a probe-based protocol once all standard senders have
// been exhausted and the cycle reaches quiescence.
func (w *Basic) Execute(ctx context.Context) {
	defer w.Cleanup()

	if len(w.senders) == 0 {
		return
	}

	w.color.Store(&white)

	label := w.String()

	var outputBuffer containers.AtomicMap[string, struct{}]
	defer outputBuffer.Clear()

	var wgStandard sync.WaitGroup
	var wgRecursive sync.WaitGroup

	var hasCycles bool

	for ndx, sender := range w.senders {
		edge := sender.Key()
		cyclical := IsCyclical(edge)

		if cyclical {
			hasCycles = true
			wgRecursive.Add(1)
			go func(index int) {
				var err error
				defer wgRecursive.Done()
				defer w.error(&err)
				defer concurrency.RecoverFromPanic(&err)
				w.ProcessCyclicalSender(ctx, index)
			}(ndx)
			continue
		}

		wgStandard.Add(1)
		go func(index int) {
			var err error
			defer wgStandard.Done()
			defer w.error(&err)
			defer concurrency.RecoverFromPanic(&err)
			defer DrainSender(w.senders[index])
			w.ProcessStandardSender(ctx, index)
		}(ndx)
	}

	wgStandard.Wait()

	defer wgRecursive.Wait()

	if w.Membership != nil {
		w.Membership.SignalReady()
		if !w.Membership.WaitForAllReady(ctx) {
			return
		}

		if !hasCycles {
			return
		}
		defer w.Cleanup()

		if w.Membership.IsLeader() {
			w.Membership.SendProbe(ctx, &Probe{
				Label: label,
			})
		}

		for {
			probe, ok := w.Membership.RecvProbe(ctx)
			if !ok {
				break
			}

			color := *w.color.Swap(&white)

			if probe.Label == label {
				if probe.Color == White && color == White {
					w.Membership.EndProbe()
					break
				}
				probe.Color = White
			}

			if color == Black {
				probe.Color = Black
			}

			if !w.Membership.SendProbe(ctx, probe) {
				break
			}
		}
	}
}
