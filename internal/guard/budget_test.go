// SPDX-License-Identifier: MIT

package guard

import (
	"context"
	"errors"
	"testing"
	"time"
)

// waitInUse waits until n slots of b are taken.
func waitInUse(t *testing.T, b *Budget[string], n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for b.InUse() != n {
		if time.Now().After(deadline) {
			t.Fatalf("%d slots taken, want %d", b.InUse(), n)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestBudget: a slot is taken at once or not at all, within the budget
// and the key's share, and freed by the last holder.
func TestBudget(t *testing.T) {
	if size, per := NewBudget[string](0, 0).Size(); size != 1 || per != 1 {
		t.Fatalf("a budget of %d, %d per key", size, per)
	}
	if _, per := NewBudget[string](2, 5).Size(); per != 2 {
		t.Fatalf("a share of %d beyond the budget", per)
	}
	b := NewBudget[string](3, 2)
	a1, a2 := b.Reserve("a"), b.Reserve("a")
	if a1 == nil || a2 == nil || b.Reserve("a") != nil || b.InUse() != 2 {
		t.Fatalf("key a: %v %v, %d in use", a1, a2, b.InUse())
	}
	c1 := b.Reserve("c")
	if c1 == nil || b.Reserve("d") != nil || b.InUse() != 3 {
		t.Fatalf("another key: %v, %d in use", c1, b.InUse())
	}
	a1.Release()
	if b.InUse() != 2 {
		t.Fatalf("%d in use after a release", b.InUse())
	}
	a3 := b.Reserve("a")
	if a3 == nil {
		t.Fatal("the freed slot was not taken")
	}
	a2.Release()
	a3.Release()
	c1.Release()
	if b.InUse() != 0 || len(b.byKey) != 0 {
		t.Fatalf("%d in use, keys %v", b.InUse(), b.byKey)
	}
}

// TestCallForHoldsTheReservation (C6, C11): a callback keeps the
// reservation of its operation until it returns, also after its caller
// stopped waiting for it and the operation ended; a callback that does
// not start, fails or returns gives it back.
func TestCallForHoldsTheReservation(t *testing.T) {
	x := NewExec()
	b := NewBudget[string](1, 1)
	r := b.Reserve("k")
	ctx := WithReservation(context.Background(), r)
	entered, gate, cancel := make(chan struct{}), make(chan struct{}), make(chan struct{})
	res := make(chan error, 1)
	go func() {
		_, err := DoFor(ctx, x, cancel, func() int {
			close(entered)
			<-gate
			return 1
		})
		res <- err
	}()
	<-entered
	close(cancel)
	if err := <-res; !errors.Is(err, ErrAbandoned) {
		t.Fatalf("abandoned call: %v", err)
	}
	r.Release() // the operation ends
	if b.InUse() != 1 || b.Reserve("other") != nil {
		t.Fatal("the slot was freed while its callback runs")
	}
	close(gate)
	waitInUse(t, b, 0)

	// A callback that does not start, panics or returns.
	r = b.Reserve("k")
	ctx = WithReservation(context.Background(), r)
	if err := x.CallFor(ctx, cancel, func() { t.Error("ran") }); !errors.Is(err, ErrStopped) {
		t.Fatalf("not started: %v", err)
	}
	if err := x.CallFor(ctx, nil, func() { panic("x") }); !errors.Is(err, ErrPanic) {
		t.Fatalf("panic: %v", err)
	}
	if v, err := DoFor(ctx, x, nil, func() int { return 2 }); err != nil || v != 2 {
		t.Fatalf("returned %d %v", v, err)
	}
	r.Release()
	if b.InUse() != 0 {
		t.Fatalf("%d in use", b.InUse())
	}
	// Without a reservation CallFor is Call.
	if err := x.CallFor(context.Background(), nil, func() {}); err != nil {
		t.Fatal(err)
	}
}
