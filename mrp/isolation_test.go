// SPDX-License-Identifier: MIT

package mrp

import (
	"sync"
	"testing"
	"time"
)

// TestOnChangeDoesNotHoldTheRing: an OnChange that blocks does not stop
// the ring state machine: the manager closes the ring and, when the tests
// stop coming around, opens it again.
func TestOnChangeDoesNotHoldTheRing(t *testing.T) {
	p := quiet
	p.TestInterval = 10 * time.Millisecond
	gate, entered := make(chan struct{}), make(chan struct{})
	defer close(gate)
	var once sync.Once
	block := func() { once.Do(func() { close(entered) }); <-gate }
	r := newRig(t, RoleManager, p, [2]bool{true, true})
	r.onChange.Store(&block)
	test := r.nextTest(0)
	r.put(1, MACTest, Frame{Test: test.Test})
	r.wait("the ring to close", func(s Status) bool { return !s.RingOpen })
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("OnChange not called")
	}
	r.wait("the ring to open while OnChange blocks", func(s Status) bool { return s.RingOpen && !s.Blocked[1] && s.Transitions == 1 })
	// Close does not wait for the blocked OnChange beyond its bound.
	done := make(chan struct{})
	go func() { _ = r.ent.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close waits for OnChange")
	}
}

// TestOnChangePanicIsContained: an OnChange that panics does not end the
// process; the state machine and the next notifications go on.
func TestOnChangePanicIsContained(t *testing.T) {
	r := newRig(t, RoleClient, quiet, [2]bool{true, false})
	fail := func() { panic("application") }
	r.onChange.Store(&fail)
	r.wait("the first port", func(s Status) bool { return s.State == StateDEIdle })
	eventually(t, 10*time.Second, "the OnChange that panics", func() bool { return r.changes.Load() >= 1 })
	before := r.changes.Load()
	r.ports[1].SetLinkUp(true)
	r.wait("the second port", func(s Status) bool { return s.State == StatePT && s.Blocked[1] })
	eventually(t, 10*time.Second, "the next OnChange", func() bool { return r.changes.Load() > before })
}
