// SPDX-License-Identifier: MIT

package guard

import (
	"errors"
	"fmt"
	"sync"

	"github.com/otfabric/go-profinet"
)

// ErrAbandoned reports a callback the caller stopped waiting for: its
// operation was ended (an AR aborted, a device stopped) or its component
// closed while it ran. The callback goes on running on its own goroutine,
// counted as abandoned until it returns; what it returns is discarded.
var ErrAbandoned = errors.New("callback abandoned while it ran")

// ErrStopped reports a callback that was not started because its
// component is closed.
var ErrStopped = errors.New("callback not run: closed")

// Exec runs the application callbacks of one component, each on a
// goroutine of its own as Call does, and accounts for them. Its caller
// waits for a callback until it ends, until the call's own cancel channel
// closes or until Stop: then the caller goes on with ErrAbandoned and the
// callback is counted as abandoned until it returns. A library goroutine
// thus never waits for application code beyond the end of the operation
// the code runs for, and Close never waits for it beyond its bound.
//
// The account belongs to the component, not to a connection or an AR: a
// callback abandoned by one AR still counts when the next one runs.
type Exec struct {
	mu        sync.Mutex
	running   int
	abandoned int
	total     uint64
	// quiet is closed while no callback runs that a caller waits for
	// (running == abandoned).
	quiet   chan struct{}
	stop    chan struct{}
	stopped bool
	// abandoning, when a test set it, runs when a wait ended before its
	// callback did, before the callback is counted as abandoned.
	abandoning func()
}

// NewExec returns an Exec that runs callbacks until Stop.
func NewExec() *Exec {
	q := make(chan struct{})
	close(q)
	return &Exec{quiet: q, stop: make(chan struct{})}
}

// call is the bookkeeping of one callback.
type call struct {
	ended, abandoned bool
}

// Call runs f on a goroutine of its own and waits for it to end, for
// cancel (nil: none) to close, or for Stop. It returns nil when f
// returned, an error wrapping ErrPanic when it panicked, ErrGoexit when it
// called runtime.Goexit, ErrAbandoned when the wait ended first and
// ErrStopped, without running f, after Stop or when cancel is closed
// already: a callback whose operation ended does not start.
func (x *Exec) Call(cancel <-chan struct{}, f func()) error {
	select {
	case <-cancel:
		return ErrStopped
	default:
	}
	x.mu.Lock()
	if x.stopped {
		x.mu.Unlock()
		return ErrStopped
	}
	x.running++
	if x.running-x.abandoned == 1 {
		x.quiet = make(chan struct{})
	}
	stop := x.stop
	x.mu.Unlock()
	c := &call{}
	done := make(chan error, 1)
	go func() {
		returned := false
		defer func() {
			var err error
			if !returned {
				if r := recover(); r != nil {
					err = fmt.Errorf("%w: %v", ErrPanic, r)
				} else {
					err = ErrGoexit
				}
			}
			x.end(c)
			done <- err
		}()
		f()
		returned = true
	}()
	select {
	case err := <-done:
		return err
	case <-cancel:
	case <-stop:
	}
	if x.abandoning != nil {
		x.abandoning()
	}
	x.mu.Lock()
	if c.ended {
		// It ended while the wait did: its result stands.
		x.mu.Unlock()
		return <-done
	}
	c.abandoned = true
	x.abandoned++
	x.total++
	x.quietLocked()
	x.mu.Unlock()
	return ErrAbandoned
}

// end accounts for a callback that ended.
func (x *Exec) end(c *call) {
	x.mu.Lock()
	c.ended = true
	x.running--
	if c.abandoned {
		x.abandoned--
	}
	x.quietLocked()
	x.mu.Unlock()
}

// quietLocked closes quiet when no callback runs that a caller waits for.
func (x *Exec) quietLocked() {
	if x.running == x.abandoned {
		select {
		case <-x.quiet:
		default:
			close(x.quiet)
		}
	}
}

// Quiet returns a channel that is closed while no callback runs that a
// caller still waits for. A callback started afterwards is not covered:
// call Quiet again.
func (x *Exec) Quiet() <-chan struct{} {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.quiet
}

// Stop abandons every running callback and refuses new ones. It is safe to
// call more than once and from multiple goroutines.
func (x *Exec) Stop() {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.stopped {
		x.stopped = true
		close(x.stop)
	}
}

// Stats returns the counts.
func (x *Exec) Stats() profinet.CallbackStats {
	x.mu.Lock()
	defer x.mu.Unlock()
	return profinet.CallbackStats{Running: x.running, Abandoned: x.abandoned, AbandonedTotal: x.total}
}

// Do runs f through x as Call does and returns what f returned. When f
// did not return (it panicked, ended its goroutine, was abandoned or not
// started) it returns the zero T and Call's error; an abandoned f writes
// its result nowhere the caller reads.
func Do[T any](x *Exec, cancel <-chan struct{}, f func() T) (T, error) {
	var res T
	if err := x.Call(cancel, func() { res = f() }); err != nil {
		var zero T
		return zero, err
	}
	return res, nil
}
