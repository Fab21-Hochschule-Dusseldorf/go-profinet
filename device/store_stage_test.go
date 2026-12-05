// SPDX-License-Identifier: MIT

package device

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/pnio"
	"github.com/otfabric/go-profinet/store"
)

// scriptStore holds one value; save and load, when set, decide what a
// call does (save, given the number of the call from 0: whether the
// value is kept and the error returned).
type scriptStore struct {
	mu    sync.Mutex
	value []byte
	saves [][]byte // every value the store kept, in order
	calls int      // Save calls
	save  func(ctx context.Context, n int) (keep bool, err error)
	load  func(ctx context.Context) error
}

func (s *scriptStore) Load(ctx context.Context, _ string) ([]byte, error) {
	if s.load != nil {
		if err := s.load(ctx); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.value == nil {
		return nil, store.ErrNotFound
	}
	return append([]byte(nil), s.value...), nil
}

func (s *scriptStore) Save(ctx context.Context, _ string, b []byte) error {
	s.mu.Lock()
	n := s.calls
	s.calls++
	s.mu.Unlock()
	keep, err := true, error(nil)
	if s.save != nil {
		keep, err = s.save(ctx, n)
	}
	if keep {
		s.mu.Lock()
		s.value = append([]byte(nil), b...)
		s.saves = append(s.saves, s.value)
		s.mu.Unlock()
	}
	return err
}

func (s *scriptStore) Delete(context.Context, string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.value = nil
	s.saves = append(s.saves, nil)
	return nil
}

func (s *scriptStore) kept() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([][]byte(nil), s.saves...)
}

func storeDevice(t *testing.T, st store.Store, timeout time.Duration) *Device {
	t.Helper()
	n := newNet(t)
	d, _ := n.device(nil, func(c *Config) {
		c.Store = st
		c.StoreTimeout = timeout
		c.CloseTimeout = 50 * time.Millisecond
	})
	return d
}

// waitStoreIdle waits until no call of the store runs.
func waitStoreIdle(t *testing.T, d *Device) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		d.storeMu.Lock()
		running := d.storeRunning
		d.storeMu.Unlock()
		if running == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("a store call did not end")
		}
	}
}

func setIM4(d *Device, v byte) error {
	return d.writeIM(func(m *IMData) { m.IM4.Signature[0] = v })
}

func im4(d *Device) byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.im.IM4.Signature[0]
}

// TestStoreBusyRefusesAnotherChange: while one change is being saved,
// another is refused at once with "resource busy" and counted.
func TestStoreBusyRefusesAnotherChange(t *testing.T) {
	g := newHoldOnce()
	st := &scriptStore{save: func(context.Context, int) (bool, error) { g.hold(); return true, nil }}
	d := storeDevice(t, st, time.Minute)
	first := make(chan error, 1)
	go func() { first <- setIM4(d, 1) }()
	within(t, g.entered, "the save")
	wantStatus(t, setIM4(d, 2), pnio.RWResourceBusy, 0)
	close(g.gate)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if s := d.Stats().Store; s.Busy != 1 || s.Saved != 1 || s.Uncertain || im4(d) != 1 {
		t.Fatalf("stats %+v, I&M4 %d", s, im4(d))
	}
}

// TestStoreTimeoutFencesUntilReconciled: a save that times out after the
// store kept the value is a failure: nothing changes in the device, the
// store is uncertain, and the next change first restores the state the
// device runs with.
func TestStoreTimeoutFencesUntilReconciled(t *testing.T) {
	st := &scriptStore{save: func(ctx context.Context, n int) (bool, error) {
		if n == 1 {
			<-ctx.Done()
			return true, ctx.Err()
		}
		return true, nil
	}}
	d := storeDevice(t, st, 50*time.Millisecond)
	if err := setIM4(d, 1); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, setIM4(d, 2), pnio.RWWriteError, 0)
	if s := d.Stats().Store; !s.Uncertain || s.Failed != 1 || im4(d) != 1 {
		t.Fatalf("stats %+v, I&M4 %d", s, im4(d))
	}
	waitStoreIdle(t, d)
	if err := setIM4(d, 3); err != nil {
		t.Fatal(err)
	}
	if s := d.Stats().Store; s.Uncertain || s.Reconciled != 1 || im4(d) != 3 {
		t.Fatalf("stats %+v, I&M4 %d", s, im4(d))
	}
	k := st.kept()
	if len(k) != 4 || string(k[2]) != string(k[0]) {
		t.Fatalf("the store did not get the confirmed state back before the next change: %q", k)
	}
}

// TestStoreErrorNotCommitted: a save that fails changes nothing in the
// device; the next change reconciles a store that holds the confirmed
// state without saving it again.
func TestStoreErrorNotCommitted(t *testing.T) {
	st := &scriptStore{save: func(_ context.Context, n int) (bool, error) {
		if n == 1 {
			return false, errors.New("disk")
		}
		return true, nil
	}}
	d := storeDevice(t, st, time.Minute)
	if err := setIM4(d, 1); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, setIM4(d, 2), pnio.RWWriteError, 0)
	if im4(d) != 1 || !d.Stats().Store.Uncertain {
		t.Fatalf("a failed save changed the device: I&M4 %d, %+v", im4(d), d.Stats().Store)
	}
	if err := setIM4(d, 3); err != nil {
		t.Fatal(err)
	}
	if k := st.kept(); len(k) != 2 {
		t.Fatalf("saves %d, want 2 (the reconcile found the confirmed state)", len(k))
	}
	if s := d.Stats().Store; s.Reconciled != 1 || s.Uncertain {
		t.Fatalf("stats %+v", s)
	}
}

// TestStoreNoReconcileWhileASaveRuns: while an abandoned save still
// runs, changes are refused (it may still store its value); once it
// returned, the next change reconciles.
func TestStoreNoReconcileWhileASaveRuns(t *testing.T) {
	g := newHoldOnce()
	st := &scriptStore{save: func(_ context.Context, n int) (bool, error) {
		if n == 0 {
			g.hold() // ignores its context
		}
		return true, nil
	}}
	d := storeDevice(t, st, 50*time.Millisecond)
	wantStatus(t, setIM4(d, 1), pnio.RWWriteError, 0)
	wantStatus(t, setIM4(d, 2), pnio.RWResourceBusy, 0)
	close(g.gate)
	waitStoreIdle(t, d)
	if err := setIM4(d, 3); err != nil {
		t.Fatal(err)
	}
	k := st.kept()
	// The late save kept I&M4 1; the reconcile removed it (the device
	// never confirmed a state), then I&M4 3 was saved.
	if len(k) != 3 || k[1] != nil || im4(d) != 3 {
		t.Fatalf("kept %q, I&M4 %d", k, im4(d))
	}
	if s := d.Stats().Store; s.Reconciled != 1 || s.Busy != 1 || s.Failed != 1 || s.Uncertain {
		t.Fatalf("stats %+v", s)
	}
}

// TestStoreReconcileFailureKeepsTheFence: a store that cannot be read
// back keeps refusing changes.
func TestStoreReconcileFailureKeepsTheFence(t *testing.T) {
	var loadErr error
	var mu sync.Mutex
	st := &scriptStore{
		save: func(_ context.Context, n int) (bool, error) {
			if n == 0 {
				return false, errors.New("disk")
			}
			return true, nil
		},
		load: func(context.Context) error { mu.Lock(); defer mu.Unlock(); return loadErr },
	}
	d := storeDevice(t, st, time.Minute)
	mu.Lock()
	loadErr = errors.New("unreadable")
	mu.Unlock()
	wantStatus(t, setIM4(d, 1), pnio.RWWriteError, 0)
	wantStatus(t, setIM4(d, 2), pnio.RWWriteError, 0)
	if s := d.Stats().Store; !s.Uncertain || s.Reconciled != 0 || im4(d) != 0 {
		t.Fatalf("stats %+v, I&M4 %d", s, im4(d))
	}
	mu.Lock()
	loadErr = nil
	mu.Unlock()
	if err := setIM4(d, 3); err != nil {
		t.Fatal(err)
	}
	if s := d.Stats().Store; s.Uncertain || s.Reconciled != 1 {
		t.Fatalf("stats %+v", s)
	}
}

// TestStorePanicIsAFailure: a Save that panics fails the change and
// leaves the store uncertain; the process goes on.
func TestStorePanicIsAFailure(t *testing.T) {
	st := &scriptStore{save: func(_ context.Context, n int) (bool, error) {
		if n == 0 {
			panic("store")
		}
		return true, nil
	}}
	d := storeDevice(t, st, time.Minute)
	wantStatus(t, setIM4(d, 1), pnio.RWWriteError, 0)
	if s := d.Stats().Store; !s.Uncertain || s.Failed != 1 {
		t.Fatalf("stats %+v", s)
	}
	if err := setIM4(d, 2); err != nil {
		t.Fatal(err)
	}
}

// TestStoreUnchangedStateApplies: a change that leaves the stored state
// as it is is applied without saving it again.
func TestStoreUnchangedStateApplies(t *testing.T) {
	st := &scriptStore{}
	d := storeDevice(t, st, time.Minute)
	for range 2 {
		if err := setIM4(d, 1); err != nil {
			t.Fatal(err)
		}
	}
	if k := st.kept(); len(k) != 1 || im4(d) != 1 {
		t.Fatalf("saves %d, I&M4 %d", len(k), im4(d))
	}
}

// TestStoreCallAfterClose: a call of the store after Close does not run
// and leaves no call counted as running.
func TestStoreCallAfterClose(t *testing.T) {
	st := &scriptStore{}
	d := storeDevice(t, st, time.Minute)
	_ = d.Close()
	ran := false
	err := d.storeCall(func(context.Context) error { ran = true; return nil })
	if err == nil || ran {
		t.Fatalf("err %v, ran %v", err, ran)
	}
	d.storeMu.Lock()
	running := d.storeRunning
	d.storeMu.Unlock()
	if running != 0 {
		t.Fatalf("%d calls running", running)
	}
}

type stateCounter struct {
	NopHandler
	n int
}

func (h *stateCounter) StateChanged(ARInfo, ARState, ARState) { h.n++ }

// TestGuardedStateChangedPassesThrough: the guarded Handler hands
// StateChanged to the application's as it is (the device queues it).
func TestGuardedStateChangedPassesThrough(t *testing.T) {
	h := &stateCounter{}
	guardedHandler{h: h}.StateChanged(ARInfo{}, ARStateParameterizing, ARStateData)
	if h.n != 1 {
		t.Fatalf("%d calls", h.n)
	}
}
