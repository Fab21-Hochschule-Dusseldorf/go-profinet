// SPDX-License-Identifier: MIT

// Package guard runs application callbacks so that one that panics or
// calls runtime.Goexit does not end the library goroutine that called it.
//
// recover sees a panic but not runtime.Goexit, which runs the deferred
// calls of its goroutine and ends it. A callback that the library calls on
// its own goroutine (the RPC worker, the DCP responder, the reporter of an
// AR's transitions) would take that goroutine with it. Call runs the
// callback on a goroutine of its own and waits for it, so the caller
// learns how it ended and goes on.
package guard

import (
	"errors"
	"fmt"
	"time"

	"github.com/otfabric/go-profinet"
)

// ErrGoexit reports a callback that ended its goroutine (runtime.Goexit,
// which t.FailNow and log.Fatal-like helpers in tests call too).
var ErrGoexit = errors.New("callback ended its goroutine")

// ErrPanic is wrapped by the error of a callback that panicked.
var ErrPanic = errors.New("callback panicked")

// Call runs f on a goroutine of its own and waits for it to end. It returns
// nil when f returned, an error wrapping ErrPanic with the value when f
// panicked, and ErrGoexit when f called runtime.Goexit. It never returns
// before f has: a callback that blocks blocks the caller.
func Call(f func()) error {
	done := make(chan error, 1)
	go func() {
		returned := false
		defer func() {
			if returned {
				done <- nil
				return
			}
			if r := recover(); r != nil {
				done <- fmt.Errorf("%w: %v", ErrPanic, r)
				return
			}
			done <- ErrGoexit
		}()
		f()
		returned = true
	}()
	return <-done
}

// Metrics returns m wrapped so that a method that panics or ends its
// goroutine (runtime.Goexit) changes nothing the caller does: the failure
// is logged as who's and the caller goes on. Each call runs on a goroutine
// of its own through x, which accounts for it: once x stops or cancel
// (nil: none) closes, the caller no longer waits for it and no further
// call starts. Wrap only a Metrics the application configured.
func Metrics(m profinet.Metrics, log profinet.Logger, who string, x *Exec, cancel <-chan struct{}) profinet.Metrics {
	return metrics{m, log, who, x, cancel}
}

// metrics is the guarded Metrics.
type metrics struct {
	m      profinet.Metrics
	log    profinet.Logger
	who    string
	x      *Exec
	cancel <-chan struct{}
}

func (g metrics) call(f func()) {
	if err := g.x.Call(g.cancel, f); err != nil && !errors.Is(err, ErrAbandoned) && !errors.Is(err, ErrStopped) {
		g.log.Warnf("%s: Metrics: %v", g.who, err)
	}
}

func (g metrics) OnStateChange(station, from, to string, err error) {
	g.call(func() { g.m.OnStateChange(station, from, to, err) })
}

func (g metrics) OnConnect(station string, d time.Duration, err error) {
	g.call(func() { g.m.OnConnect(station, d, err) })
}

func (g metrics) OnAbort(station string, err error) {
	g.call(func() { g.m.OnAbort(station, err) })
}

func (g metrics) OnRecord(station, op string, index uint16, d time.Duration, err error) {
	g.call(func() { g.m.OnRecord(station, op, index, d, err) })
}

func (g metrics) OnAlarm(station, typ string, high bool) {
	g.call(func() { g.m.OnAlarm(station, typ, high) })
}

func (g metrics) OnRetry(station string, attempt int, wait time.Duration, err error) {
	g.call(func() { g.m.OnRetry(station, attempt, wait, err) })
}
