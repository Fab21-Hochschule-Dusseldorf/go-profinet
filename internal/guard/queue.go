// SPDX-License-Identifier: MIT

package guard

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-profinet"
)

// QueueSize is the number of observations a Queue holds before it drops.
const QueueSize = 256

// Queue delivers observations (calls into the application that report
// and decide nothing: Metrics, Events, audit events, change
// notifications) on one goroutine of its own, in their order. Post never
// waits: an observation that does not fit is dropped and counted. A
// callback that panics or ends its goroutine (runtime.Goexit) is counted
// as failed and delivery goes on with the next one, on a new goroutine
// after a Goexit. Close waits for the queue at most its bound; past it,
// the callback in progress is abandoned and the observations still
// queued are dropped, both counted.
type Queue[T any] struct {
	handle func(T)
	// fail, if set, learns of a callback that panicked or ended its
	// goroutine.
	fail    func(error)
	mu      sync.Mutex
	closed  bool
	q       chan T
	abandon chan struct{}
	once    sync.Once
	done    chan struct{}
	// busy is set while a callback runs; Close counts it as abandoned
	// when it stops waiting.
	busy bool
	// pending counts the observations queued or running; drained is
	// closed while it is zero.
	pending int
	drained chan struct{}

	delivered, dropped, failed, abandoned atomic.Uint64
}

// NewQueue starts a Queue of size observations (QueueSize when size is
// below 1) that handle delivers.
func NewQueue[T any](size int, handle func(T)) *Queue[T] {
	if size < 1 {
		size = QueueSize
	}
	dr := make(chan struct{})
	close(dr)
	q := &Queue[T]{handle: handle, q: make(chan T, size), abandon: make(chan struct{}), done: make(chan struct{}), drained: dr}
	go q.run()
	return q
}

// NewFuncQueue starts a Queue of calls; fail (nil: none) learns of a call
// that panicked (an error wrapping ErrPanic) or ended its goroutine
// (ErrGoexit), on the queue's goroutine.
func NewFuncQueue(size int, fail func(error)) *Queue[func()] {
	q := NewQueue(size, func(f func()) { f() })
	q.fail = fail
	return q
}

func (q *Queue[T]) run() {
	clean := false
	defer func() {
		if !clean {
			// The callback ended this goroutine (runtime.Goexit): it is
			// counted, and a new goroutine goes on.
			q.endCall(false, ErrGoexit)
			go q.run()
		}
	}()
	for v := range q.q {
		select {
		case <-q.abandon:
			q.dropped.Add(1)
			q.settle()
			continue
		default:
		}
		q.deliver(v)
	}
	clean = true
	close(q.done)
}

func (q *Queue[T]) deliver(v T) {
	q.mu.Lock()
	q.busy = true
	q.mu.Unlock()
	returned := false
	defer func() {
		if r := recover(); r != nil {
			q.endCall(false, fmt.Errorf("%w: %v", ErrPanic, r))
			return
		}
		if returned {
			q.endCall(true, nil)
		}
	}()
	q.handle(v)
	returned = true
}

// endCall accounts for the callback that ended: delivered when it
// returned, failed when it did not. One Close abandoned stays counted as
// abandoned only.
func (q *Queue[T]) endCall(ok bool, err error) {
	q.mu.Lock()
	wasBusy := q.busy
	q.busy = false
	q.mu.Unlock()
	defer q.settle()
	if !wasBusy {
		return
	}
	if ok {
		q.delivered.Add(1)
		return
	}
	q.failed.Add(1)
	if q.fail != nil {
		q.fail(err)
	}
}

// settle accounts for an observation that left the queue.
func (q *Queue[T]) settle() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.pending--; q.pending == 0 {
		close(q.drained)
	}
}

// Drained returns a channel that is closed while no observation is
// queued or running. One posted afterwards is not covered: call Drained
// again. That of a nil Queue is closed.
func (q *Queue[T]) Drained() <-chan struct{} {
	if q == nil {
		c := make(chan struct{})
		close(c)
		return c
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.drained
}

// Post queues v, or drops and counts it when the queue is full or
// closed. It reports whether v was queued. A nil Queue takes nothing.
func (q *Queue[T]) Post(v T) bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		q.dropped.Add(1)
		return false
	}
	select {
	case q.q <- v:
		if q.pending++; q.pending == 1 {
			q.drained = make(chan struct{})
		}
		return true
	default:
		q.dropped.Add(1)
		return false
	}
}

// Close delivers the observations queued and stops the queue, waiting at
// most bound. Past it, the callback in progress is abandoned (it ends on
// its own goroutine) and the observations still queued are dropped; both
// are counted. Observations posted after Close are dropped and counted.
// Close reports whether the queue stopped within the bound. It is safe
// to call more than once.
func (q *Queue[T]) Close(bound time.Duration) bool {
	if q == nil {
		return true
	}
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.q)
	}
	q.mu.Unlock()
	t := time.NewTimer(bound)
	defer t.Stop()
	select {
	case <-q.done:
		return true
	case <-t.C:
	}
	q.once.Do(func() {
		close(q.abandon)
		q.mu.Lock()
		if q.busy {
			q.busy = false
			q.abandoned.Add(1)
		}
		q.mu.Unlock()
	})
	select {
	case <-q.done:
		return true
	default:
		return false
	}
}

// Stats returns the counts; those of a nil Queue are zero.
func (q *Queue[T]) Stats() profinet.ObservationStats {
	if q == nil {
		return profinet.ObservationStats{}
	}
	return profinet.ObservationStats{
		Delivered: q.delivered.Load(),
		Dropped:   q.dropped.Load(),
		Failed:    q.failed.Load(),
		Abandoned: q.abandoned.Load(),
	}
}

// ObserveMetrics returns m wrapped so that each method is posted to q
// and returns at once: the caller never waits for the application's
// Metrics, and an observation that does not fit is dropped and counted
// in q's Stats. Wrap only a Metrics the application configured.
func ObserveMetrics(m profinet.Metrics, q *Queue[func()]) profinet.Metrics {
	return observed{m, q}
}

type observed struct {
	m profinet.Metrics
	q *Queue[func()]
}

func (o observed) OnStateChange(station, from, to string, err error) {
	o.q.Post(func() { o.m.OnStateChange(station, from, to, err) })
}

func (o observed) OnConnect(station string, d time.Duration, err error) {
	o.q.Post(func() { o.m.OnConnect(station, d, err) })
}

func (o observed) OnAbort(station string, err error) {
	o.q.Post(func() { o.m.OnAbort(station, err) })
}

func (o observed) OnRecord(station, op string, index uint16, d time.Duration, err error) {
	o.q.Post(func() { o.m.OnRecord(station, op, index, d, err) })
}

func (o observed) OnAlarm(station, typ string, high bool) {
	o.q.Post(func() { o.m.OnAlarm(station, typ, high) })
}

func (o observed) OnRetry(station string, attempt int, wait time.Duration, err error) {
	o.q.Post(func() { o.m.OnRetry(station, attempt, wait, err) })
}
