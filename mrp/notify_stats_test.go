// SPDX-License-Identifier: MIT

package mrp

import (
	"sync"
	"testing"
	"time"
)

// TestNotificationsCoalesceAndAbandon: the changes made while OnChange
// blocks are coalesced (counted as dropped), and an OnChange that Close
// stops waiting for is counted as abandoned.
func TestNotificationsCoalesceAndAbandon(t *testing.T) {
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
	r.wait("the ring to open", func(s Status) bool { return s.RingOpen && s.Transitions == 1 })
	if n := r.ent.Notifications(); n.Dropped == 0 {
		t.Fatalf("notifications %+v: the changes made while OnChange blocked were not coalesced", n)
	}
	done := make(chan struct{})
	go func() { _ = r.ent.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close waits for OnChange")
	}
	if n := r.ent.Notifications(); n.Abandoned != 1 {
		t.Fatalf("notifications %+v", n)
	}
}

// TestNotificationFailuresCounted: an OnChange that panics is counted.
func TestNotificationFailuresCounted(t *testing.T) {
	r := newRig(t, RoleClient, quiet, [2]bool{true, false})
	fail := func() { panic("application") }
	r.onChange.Store(&fail)
	r.wait("the first port", func(s Status) bool { return s.State == StateDEIdle })
	eventually(t, 10*time.Second, "the failure counted", func() bool { return r.ent.Notifications().Failed >= 1 })
}
