// SPDX-License-Identifier: MIT

package guard

import (
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
)

// TestQueueOrderAndFailures: observations are delivered in their order;
// one that panics or ends its goroutine is counted as failed and the
// queue goes on with the next.
func TestQueueOrderAndFailures(t *testing.T) {
	var got []int
	q := NewQueue(8, func(v int) {
		switch v {
		case 2:
			panic("observer")
		case 4:
			runtime.Goexit()
		}
		got = append(got, v)
	})
	for v := range 6 {
		if !q.Post(v) {
			t.Fatalf("%d not queued", v)
		}
	}
	if !q.Close(time.Minute) {
		t.Fatal("not stopped")
	}
	if len(got) != 4 || got[0] != 0 || got[1] != 1 || got[2] != 3 || got[3] != 5 {
		t.Fatalf("delivered %v", got)
	}
	if st := q.Stats(); st != (profinet.ObservationStats{Delivered: 4, Failed: 2}) {
		t.Fatalf("stats %+v", st)
	}
	if q.Post(9) || q.Stats().Dropped != 1 {
		t.Fatalf("after Close: %+v", q.Stats())
	}
	if !q.Close(0) {
		t.Fatal("a second Close: not stopped")
	}
}

// TestQueueNeverWaits: Post does not wait for a callback that blocks;
// what does not fit is dropped and counted, and Close abandons the
// callback after its bound.
func TestQueueNeverWaits(t *testing.T) {
	entered, gate := make(chan struct{}), make(chan struct{})
	var n atomic.Int32
	q := NewFuncQueue(2, nil)
	q.Post(func() { close(entered); <-gate })
	<-entered
	for range 5 {
		q.Post(func() { n.Add(1) })
	}
	if st := q.Stats(); st.Dropped != 3 {
		t.Fatalf("stats %+v", st)
	}
	if q.Close(time.Millisecond) {
		t.Fatal("Close reported the queue stopped while a callback blocks")
	}
	close(gate)
	if !q.Close(time.Minute) {
		t.Fatal("not stopped once the callback returned")
	}
	if st := q.Stats(); st != (profinet.ObservationStats{Dropped: 5, Abandoned: 1}) || n.Load() != 0 {
		t.Fatalf("stats %+v, ran %d", st, n.Load())
	}
}

// TestQueueNil: a nil Queue takes nothing and stops at once.
func TestQueueNil(t *testing.T) {
	var q *Queue[func()]
	if q.Post(func() {}) || !q.Close(0) || q.Stats() != (profinet.ObservationStats{}) {
		t.Fatal("nil Queue")
	}
}

type countMetrics struct {
	profinet.NopMetrics
	n atomic.Int32
}

func (m *countMetrics) OnStateChange(string, string, string, error)           { m.n.Add(1) }
func (m *countMetrics) OnConnect(string, time.Duration, error)                { m.n.Add(1) }
func (m *countMetrics) OnAbort(string, error)                                 { m.n.Add(1) }
func (m *countMetrics) OnRecord(string, string, uint16, time.Duration, error) { m.n.Add(1) }
func (m *countMetrics) OnAlarm(string, string, bool)                          { m.n.Add(1) }
func (m *countMetrics) OnRetry(string, int, time.Duration, error)             { m.n.Add(1) }

// TestObserveMetrics: every method reaches the Metrics through the queue.
func TestObserveMetrics(t *testing.T) {
	m := &countMetrics{}
	q := NewFuncQueue(0, nil)
	o := ObserveMetrics(m, q)
	o.OnStateChange("s", "a", "b", nil)
	o.OnConnect("s", 0, nil)
	o.OnAbort("s", nil)
	o.OnRecord("s", "read", 1, 0, nil)
	o.OnAlarm("s", "Process", true)
	o.OnRetry("s", 1, 0, nil)
	q.Close(time.Minute)
	if m.n.Load() != 6 || q.Stats().Delivered != 6 {
		t.Fatalf("%d calls, %+v", m.n.Load(), q.Stats())
	}
}

// TestQueueDrainedAndFail: Drained closes once the queue is empty, and
// the fail hook learns of each failed callback.
func TestQueueDrainedAndFail(t *testing.T) {
	var errs []error
	q := NewFuncQueue(4, func(err error) { errs = append(errs, err) })
	select {
	case <-q.Drained():
	default:
		t.Fatal("an empty queue is not drained")
	}
	gate := make(chan struct{})
	q.Post(func() { <-gate })
	q.Post(func() { panic("x") })
	q.Post(runtime.Goexit)
	d := q.Drained()
	select {
	case <-d:
		t.Fatal("drained while a callback blocks")
	default:
	}
	close(gate)
	<-d
	if len(errs) != 2 || !errors.Is(errs[0], ErrPanic) || !errors.Is(errs[1], ErrGoexit) {
		t.Fatalf("errors %v", errs)
	}
	var nq *Queue[int]
	<-nq.Drained()
	q.Close(time.Minute)
}
