// SPDX-License-Identifier: MIT

package guard

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// Budget bounds the operations of one category that may run application
// code at once, in all and per key (a source of requests). A slot is
// taken at once or not at all (Reserve never waits), and it stays taken
// until the operation that took it has ended and every callback it
// started through CallFor or DoFor has returned, abandoned ones included:
// a callback that never returns keeps its slot, so the goroutines of a
// category stay bounded by its slots, and those of one key by its share.
type Budget[K comparable] struct {
	size, perKey int

	mu    sync.Mutex
	inUse int
	byKey map[K]int
}

// NewBudget returns a budget of size slots, of which one key may hold at
// most perKey; values below 1 mean 1, and perKey is at most size.
func NewBudget[K comparable](size, perKey int) *Budget[K] {
	size = max(size, 1)
	return &Budget[K]{size: size, perKey: min(max(perKey, 1), size), byKey: map[K]int{}}
}

// Reserve takes a slot for key, or returns nil at once when none is free
// or key holds its share.
func (b *Budget[K]) Reserve(key K) *Reservation[K] {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.inUse >= b.size || b.byKey[key] >= b.perKey {
		return nil
	}
	b.inUse++
	b.byKey[key]++
	r := &Reservation[K]{b: b, key: key}
	r.refs.Store(1)
	return r
}

// InUse returns the slots taken.
func (b *Budget[K]) InUse() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inUse
}

// Size returns the number of slots and the share of one key.
func (b *Budget[K]) Size() (size, perKey int) { return b.size, b.perKey }

func (b *Budget[K]) free(key K) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inUse--
	if b.byKey[key]--; b.byKey[key] == 0 {
		delete(b.byKey, key)
	}
}

// Reservation is a slot of a Budget, held by the operation that took it
// and by the callbacks it started. The operation calls Release once when
// it ends; the slot is free when the last holder has released it.
type Reservation[K comparable] struct {
	b    *Budget[K]
	key  K
	refs atomic.Int32
}

func (r *Reservation[K]) hold() { r.refs.Add(1) }

// Release ends one holder; the last frees the slot.
func (r *Reservation[K]) Release() {
	if r.refs.Add(-1) == 0 {
		r.b.free(r.key)
	}
}

// Holder is a reservation a context carries for CallFor and DoFor.
type Holder interface {
	hold()
	Release()
}

type reservationKey struct{}

// WithReservation returns ctx carrying r, for CallFor and DoFor.
func WithReservation(ctx context.Context, r Holder) context.Context {
	return context.WithValue(ctx, reservationKey{}, r)
}

// reservationOf returns the reservation ctx carries; nil when none.
func reservationOf(ctx context.Context) Holder {
	r, _ := ctx.Value(reservationKey{}).(Holder)
	return r
}

// CallFor is Call for a callback of the operation whose context is ctx:
// the reservation ctx carries, if any, is held until f returns, also
// after the caller stopped waiting for it.
func (x *Exec) CallFor(ctx context.Context, cancel <-chan struct{}, f func()) error {
	r := reservationOf(ctx)
	if r == nil {
		return x.Call(cancel, f)
	}
	r.hold()
	err := x.Call(cancel, func() {
		defer r.Release()
		f()
	})
	if errors.Is(err, ErrStopped) {
		// f did not start.
		r.Release()
	}
	return err
}

// DoFor is Do through CallFor.
func DoFor[T any](ctx context.Context, x *Exec, cancel <-chan struct{}, f func() T) (T, error) {
	var res T
	if err := x.CallFor(ctx, cancel, func() { res = f() }); err != nil {
		var zero T
		return zero, err
	}
	return res, nil
}
