// SPDX-License-Identifier: MIT

package controller

import (
	"context"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/internal/guard"
)

// TestRefusedOnTheControllersGoroutine: a refusal made on a goroutine of
// the controller reaches Refused through the observation queue; one made
// on the application's goroutine reaches it on that goroutine.
func TestRefusedOnTheControllersGoroutine(t *testing.T) {
	got := make(chan Refusal, 2)
	l, err := newAllow(&Allowlist{Operations: []Operation{OpConnect}, Refused: func(r Refusal) { got <- r }}, nil)
	if err != nil {
		t.Fatal(err)
	}
	q := guard.NewFuncQueue(4, func(error) {})
	t.Cleanup(func() { q.Close(time.Second) })
	l.observe(q)
	if err := l.check(ownContext(context.Background()), Refusal{Op: OpWrite}); err == nil {
		t.Fatal("a write allowed")
	}
	select {
	case r := <-got:
		if r.Op != OpWrite {
			t.Fatalf("refusal %+v", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no refusal")
	}
	<-q.Drained()
	if s := q.Stats(); s.Delivered != 1 {
		t.Fatalf("queue %+v", s)
	}
	if err := l.check(context.Background(), Refusal{Op: OpRead}); err == nil {
		t.Fatal("a read allowed")
	}
	select {
	case r := <-got:
		if r.Op != OpRead {
			t.Fatalf("refusal %+v", r)
		}
	default:
		t.Fatal("the application's refusal was not reported on its goroutine")
	}
	if s := q.Stats(); s.Delivered != 1 {
		t.Fatalf("queue %+v", s)
	}
}

// TestControllerCallbacks: a controller without Metrics, Refused or
// Logger counts no observation.
func TestControllerCallbacks(t *testing.T) {
	n := newNet(t)
	c, _ := n.controller()
	if s := c.Callbacks(); s.Observations.Delivered != 0 || s.Log.Delivered != 0 {
		t.Fatalf("callbacks %+v", s)
	}
}

// TestNotifyKeepsTheNewest: the notice of an older transition, which
// can come after a newer one's (whose notification was dropped), does not
// replace it.
func TestNotifyKeepsTheNewest(t *testing.T) {
	d := &Device{}
	d.notify(2, StateRunning)
	d.notify(1, StateConnecting)
	if d.notified != StateRunning || d.notifiedSeq != 2 {
		t.Fatalf("notified %s at %d", d.notified, d.notifiedSeq)
	}
}
