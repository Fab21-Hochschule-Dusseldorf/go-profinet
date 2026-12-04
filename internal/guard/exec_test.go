// SPDX-License-Identifier: MIT

package guard

import (
	"errors"
	"runtime"
	"testing"

	"github.com/otfabric/go-profinet"
)

// TestExecCall: a callback that returns, panics or ends its goroutine is
// reported as Call reports it, and nothing stays counted.
func TestExecCall(t *testing.T) {
	x := NewExec()
	ran := false
	if err := x.Call(nil, func() { ran = true }); err != nil || !ran {
		t.Fatalf("Call = %v, ran %v", err, ran)
	}
	if err := x.Call(nil, func() { panic("boom") }); !errors.Is(err, ErrPanic) {
		t.Fatalf("panic: %v", err)
	}
	if err := x.Call(nil, runtime.Goexit); !errors.Is(err, ErrGoexit) {
		t.Fatalf("Goexit: %v", err)
	}
	if v, err := Do(x, nil, func() int { return 7 }); v != 7 || err != nil {
		t.Fatalf("Do = %d, %v", v, err)
	}
	if v, err := Do(x, nil, func() int { panic("boom") }); v != 0 || !errors.Is(err, ErrPanic) {
		t.Fatalf("Do panic = %d, %v", v, err)
	}
	if s := x.Stats(); s != (profinet.CallbackStats{}) {
		t.Fatalf("stats %+v", s)
	}
	select {
	case <-x.Quiet():
	default:
		t.Fatal("not quiet without a callback")
	}
}

// TestExecAbandon (C1, C11): a callback that blocks is abandoned when its
// cancel channel closes or the Exec stops; it is counted until it
// returns, and what it returns reaches nobody.
func TestExecAbandon(t *testing.T) {
	x := NewExec()
	gate, entered := make(chan struct{}), make(chan struct{}, 2)
	cancel := make(chan struct{})
	res := make(chan error, 1)
	go func() {
		_, err := Do(x, cancel, func() int { entered <- struct{}{}; <-gate; return 1 })
		res <- err
	}()
	<-entered
	select {
	case <-x.Quiet():
		t.Fatal("quiet while a callback is waited for")
	default:
	}
	quiet := x.Quiet()
	close(cancel)
	if err := <-res; !errors.Is(err, ErrAbandoned) {
		t.Fatalf("cancelled: %v", err)
	}
	<-quiet // an abandoned callback is waited for by nobody
	if s := x.Stats(); s.Running != 1 || s.Abandoned != 1 || s.AbandonedTotal != 1 {
		t.Fatalf("after cancel %+v", s)
	}
	// A call whose cancel channel is closed already does not start.
	if err := x.Call(cancel, func() { t.Error("ran") }); !errors.Is(err, ErrStopped) {
		t.Fatalf("pre-cancelled: %v", err)
	}
	// Stop abandons the callbacks running and refuses new ones.
	go func() { res <- x.Call(nil, func() { entered <- struct{}{}; <-gate }) }()
	<-entered
	x.Stop()
	x.Stop()
	if err := <-res; !errors.Is(err, ErrAbandoned) {
		t.Fatalf("stopped: %v", err)
	}
	if err := x.Call(nil, func() { t.Error("ran") }); !errors.Is(err, ErrStopped) {
		t.Fatalf("after Stop: %v", err)
	}
	if s := x.Stats(); s.Running != 2 || s.Abandoned != 2 || s.AbandonedTotal != 2 {
		t.Fatalf("after Stop %+v", s)
	}
	close(gate)
	// Both end; the account comes back to zero, the total stays.
	for x.Stats().Running != 0 {
		runtime.Gosched()
	}
	if s := x.Stats(); s.Abandoned != 0 || s.AbandonedTotal != 2 {
		t.Fatalf("after the callbacks ended %+v", s)
	}
}

// TestExecEndsWhileAbandoned: a callback that ends while its caller is
// abandoning it keeps its result and is not counted as abandoned.
func TestExecEndsWhileAbandoned(t *testing.T) {
	x := NewExec()
	cancel, proceed := make(chan struct{}), make(chan struct{})
	x.abandoning = func() {
		close(proceed)
		for x.Stats().Running != 0 {
			runtime.Gosched()
		}
	}
	err := x.Call(cancel, func() {
		close(cancel)
		<-proceed
		panic("late")
	})
	if !errors.Is(err, ErrPanic) {
		t.Fatalf("Call = %v, want the callback's own end", err)
	}
	if s := x.Stats(); s != (profinet.CallbackStats{}) {
		t.Fatalf("stats %+v", s)
	}
}
