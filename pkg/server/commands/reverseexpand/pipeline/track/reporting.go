package track

import (
	"context"
	"sync"
	"sync/atomic"
)

// Reporter updates a single entry in a StatusPool. Not safe for concurrent use.
type Reporter struct {
	index  int
	parent *StatusPool
}

func (r *Reporter) Report() {
	r.parent.set(r.index)
}

func (r *Reporter) Inc() {
	r.parent.inc()
}

func (r *Reporter) Dec() {
	r.parent.dec()
}

// Wait blocks until fn returns true for the pool's aggregate status.
func (r *Reporter) Wait(ctx context.Context) bool {
	return r.parent.Wait(ctx)
}

// StatusPool aggregates boolean statuses from multiple sources.
// Returns true if any source is true.
type StatusPool struct {
	mu         sync.Mutex
	pool       []bool
	inflight   atomic.Int64
	total      atomic.Int64
	zero       atomic.Bool
	ready      chan struct{}
	quiescence chan struct{}
}

func NewStatusPool() *StatusPool {
	var sp StatusPool
	sp.ready = make(chan struct{})
	sp.quiescence = make(chan struct{})
	return &sp
}

func (sp *StatusPool) inc() int64 {
	sp.total.Add(1)
	return sp.inflight.Add(1)
}

func (sp *StatusPool) dec() int64 {
	value := sp.inflight.Add(-1)
	if value == 0 {
		if !sp.zero.Swap(true) {
			close(sp.quiescence)
		}
	}
	return value
}

// Register adds a source and returns its Reporter. Thread safe.
func (sp *StatusPool) Register() *Reporter {
	sp.pool = append(sp.pool, true)
	index := len(sp.pool) - 1

	return &Reporter{
		index:  index,
		parent: sp,
	}
}

func (sp *StatusPool) set(index int) {
	if sp.pool[index] {
		sp.mu.Lock()
		defer sp.mu.Unlock()
		sp.pool[index] = false

		for _, value := range sp.pool {
			if value {
				return
			}
		}
		close(sp.ready)
	}
}

// Wait blocks until fn returns true, re-evaluating on each status change.
func (sp *StatusPool) Wait(ctx context.Context) bool {
	select {
	case <-sp.ready:
	case <-ctx.Done():
		return false
	}

	if sp.total.Load() > 0 {
		select {
		case <-sp.quiescence:
		case <-ctx.Done():
			return false
		}
	}
	return true
}
