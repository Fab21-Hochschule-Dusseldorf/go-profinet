// SPDX-License-Identifier: MIT

package dcp

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// spyStation is a fakeStation that also takes DHCP options and counts
// every call that would change the device.
type spyStation struct {
	*fakeStation
	calls  atomic.Int32
	misbeh atomic.Value // func(), run by SetName
}

func (s *spyStation) SetName(name string, permanent bool) BlockError {
	s.calls.Add(1)
	if f, _ := s.misbeh.Load().(func()); f != nil {
		f()
	}
	return s.fakeStation.SetName(name, permanent)
}

func (s *spyStation) SetIP(ip IPSuite, permanent bool) BlockError {
	s.calls.Add(1)
	return s.fakeStation.SetIP(ip, permanent)
}

func (s *spyStation) Signal() BlockError {
	s.calls.Add(1)
	return s.fakeStation.Signal()
}

func (s *spyStation) ResetToFactory(mode uint16) BlockError {
	s.calls.Add(1)
	return s.fakeStation.ResetToFactory(mode)
}

func (s *spyStation) SetDHCP(DHCPParameter, bool) BlockError {
	s.calls.Add(1)
	return BlockErrorNone
}

func newSpy() *spyStation { return &spyStation{fakeStation: testStation()} }

// TestAuthorizeRefusesEverySetBlock sweeps every option with suboption 1,
// and every suboption of the options the responder serves (IP, Device,
// DHCP, Control), through a decision that refuses everything: no block
// reaches the station, each is answered "SET not possible by local
// reasons" and audited as denied, and the transaction brackets are not
// asked.
func TestAuthorizeRefusesEverySetBlock(t *testing.T) {
	st := newSpy()
	audit := &auditLog{}
	var asked atomic.Int32
	refuse := func(_ context.Context, r SetRequest) error {
		asked.Add(1)
		if r.Source != clientMAC {
			t.Errorf("source %s", r.Source)
		}
		return errors.New("no")
	}
	r, c, _ := newResponderClient(t, st, ResponderOptions{Policy: Policy{Authorize: refuse, Audit: audit.add}})
	var ids []BlockID
	for o := range 256 {
		ids = append(ids, NewBlockID(Option(o), 1))
	}
	for _, o := range []Option{OptionIP, OptionDeviceProperties, OptionDHCP, OptionControl} {
		for sub := range 256 {
			if sub != 1 {
				ids = append(ids, NewBlockID(o, uint8(sub)))
			}
		}
	}
	ctx := context.Background()
	want := 0
	for len(ids) > 0 {
		n := min(40, len(ids))
		blocks := []SetBlock{{ID: CtrlStart}}
		for _, id := range ids[:n] {
			if id == CtrlStart || id == CtrlStop {
				continue
			}
			blocks = append(blocks, SetBlock{ID: id, Data: []byte{0, 1}})
			want++
		}
		blocks = append(blocks, SetBlock{ID: CtrlStop})
		ids = ids[n:]
		if err := c.Set(ctx, devMAC, blocks...); !isBlockError(err, BlockErrorSetNotPossible) {
			t.Fatalf("set: %v", err)
		}
	}
	if n := st.calls.Load(); n != 0 {
		t.Fatalf("%d station calls", n)
	}
	if int(asked.Load()) != want {
		t.Fatalf("asked %d, want %d", asked.Load(), want)
	}
	denied := 0
	<-r.audits.Drained()
	for _, e := range audit.events() {
		if e.Outcome != AuditDenied || e.Error != BlockErrorSetNotPossible {
			t.Fatalf("audit %+v", e)
		}
		denied++
	}
	// Each Set brings up to 40 events at once into a queue of 256: those
	// that do not fit are dropped and counted, not lost unnoticed.
	obs := r.Stats().Callbacks.Observations
	if denied+int(obs.Dropped) != want || int(obs.Delivered) != denied || int(r.Stats().Refused) != want {
		t.Fatalf("audited %d dropped %d refused %d, want %d", denied, obs.Dropped, r.Stats().Refused, want)
	}
	if id, err := c.GetIdentity(ctx, devMAC); err != nil || id.NameOfStation != "dev" {
		t.Fatalf("get %+v %v", id, err)
	}
}

// TestAuthorizeAllowsAndSelects: an allowing decision applies the block
// and gets a copy of its data; a *RefusalError selects the BlockError.
func TestAuthorizeAllowsAndSelects(t *testing.T) {
	st := newSpy()
	var mu sync.Mutex
	var seen []SetRequest
	decide := func(_ context.Context, r SetRequest) error {
		mu.Lock()
		seen = append(seen, r)
		mu.Unlock()
		if r.Block == CtrlSignal {
			return &RefusalError{Code: BlockErrorInOperation}
		}
		if r.Block == CtrlReset {
			return &RefusalError{} // BlockErrorNone selects nothing: the default
		}
		r.Data[0] = 'X' // a copy: the station still gets "new"
		return nil
	}
	_, c, _ := newResponderClient(t, st, ResponderOptions{Policy: Policy{Authorize: decide}})
	ctx := context.Background()
	if err := c.SetName(ctx, devMAC, "new", true); err != nil {
		t.Fatal(err)
	}
	if err := c.Signal(ctx, devMAC); !isBlockError(err, BlockErrorInOperation) {
		t.Fatalf("signal: %v", err)
	}
	if err := c.ResetToFactory(ctx, devMAC, ResetCommunication); !isBlockError(err, BlockErrorSetNotPossible) {
		t.Fatalf("reset: %v", err)
	}
	if st.Identity().NameOfStation != "new" || st.calls.Load() != 1 {
		t.Fatalf("station %q, %d calls", st.Identity().NameOfStation, st.calls.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 3 || seen[0].Block != DeviceName || seen[0].Qualifier&QualifierPermanent == 0 {
		t.Fatalf("seen %+v", seen)
	}
	if (&RefusalError{Code: BlockErrorInOperation}).Error() == "" || AuditDenied.String() != "denied" {
		t.Fatal("strings")
	}
}

// TestAuthorizeFailures: a decision that panics or ends its goroutine
// refuses, and the responder goes on answering.
func TestAuthorizeFailures(t *testing.T) {
	for name, f := range map[string]func(){"panic": func() { panic("decision") }, "goexit": runtime.Goexit} {
		t.Run(name, func(t *testing.T) {
			st := newSpy()
			_, c, _ := newResponderClient(t, st, ResponderOptions{Policy: Policy{Authorize: func(context.Context, SetRequest) error {
				f()
				return nil
			}}})
			ctx := context.Background()
			if err := c.SetName(ctx, devMAC, "new", true); !isBlockError(err, BlockErrorSetNotPossible) {
				t.Fatalf("set: %v", err)
			}
			if id, err := c.GetIdentity(ctx, devMAC); err != nil || id.NameOfStation != "dev" || st.calls.Load() != 0 {
				t.Fatalf("after: %+v %v %d", id, err, st.calls.Load())
			}
		})
	}
}

// TestAuthorizeLateAllow: a decision that allows after the responder
// closed refuses; while it blocks nothing is applied.
func TestAuthorizeLateAllow(t *testing.T) {
	st := newSpy()
	entered, returned := make(chan struct{}), make(chan struct{})
	decide := func(ctx context.Context, _ SetRequest) error {
		close(entered)
		<-ctx.Done()
		defer close(returned)
		return nil
	}
	r, c, _ := newResponderClient(t, st, ResponderOptions{Policy: Policy{Authorize: decide}})
	done := make(chan error, 1)
	go func() { done <- c.SetName(context.Background(), devMAC, "new", true) }()
	<-entered
	time.Sleep(20 * time.Millisecond)
	if st.calls.Load() != 0 {
		t.Fatal("applied while the decision blocks")
	}
	_ = r.Close()
	<-returned
	if err := <-done; err == nil {
		t.Log("the Set was answered before the responder closed")
	}
	if st.calls.Load() != 0 || st.Identity().NameOfStation != "dev" {
		t.Fatalf("late allow applied: %d calls", st.calls.Load())
	}
}

// TestStationAndAuditFailures: a station method or an Audit callback that
// panics or ends its goroutine does not end the responder.
func TestStationAndAuditFailures(t *testing.T) {
	for name, f := range map[string]func(){"panic": func() { panic("station") }, "goexit": runtime.Goexit} {
		t.Run(name, func(t *testing.T) {
			st := newSpy()
			st.misbeh.Store(f)
			var audits atomic.Int32
			audit := func(AuditEvent) {
				audits.Add(1)
				f()
			}
			r, c, _ := newResponderClient(t, st, ResponderOptions{Policy: Policy{Audit: audit}})
			ctx := context.Background()
			if err := c.SetName(ctx, devMAC, "new", true); !isBlockError(err, BlockErrorSetNotPossible) {
				t.Fatalf("set: %v", err)
			}
			if err := c.Signal(ctx, devMAC); err != nil {
				t.Fatalf("signal after: %v", err)
			}
			// Failed is counted once the call has failed, after it started.
			waitFor(t, "2 audits failed", func() bool { return r.Stats().Callbacks.Observations.Failed == 2 })
			if n := audits.Load(); n != 2 {
				t.Fatalf("%d audits", n)
			}
		})
	}
}

// TestCloseAbandonsAPolicyCallback (C1, C11): Close returns while a
// Policy.Authorize or Policy.Audit ignores its context and blocks; the
// callback is counted as abandoned until it returns, and a late allow
// applies nothing.
func TestCloseAbandonsAPolicyCallback(t *testing.T) {
	for _, which := range []string{"Authorize", "Audit"} {
		t.Run(which, func(t *testing.T) {
			st := newSpy()
			entered, gate := make(chan struct{}), make(chan struct{})
			var once sync.Once
			hold := func() {
				once.Do(func() { close(entered) })
				<-gate
			}
			pol := Policy{Authorize: func(context.Context, SetRequest) error { hold(); return nil }}
			if which == "Audit" {
				pol = Policy{Audit: func(AuditEvent) { hold() }}
			}
			r, c, _ := newResponderClient(t, st, ResponderOptions{Policy: pol})
			go func() { _ = c.SetName(context.Background(), devMAC, "new", true) }()
			<-entered
			closed := make(chan struct{})
			go func() {
				_ = r.Close()
				close(closed)
			}()
			select {
			case <-closed:
			case <-time.After(10 * time.Second):
				t.Fatal("Close waits for the policy")
			}
			s := r.Stats().Callbacks
			if which == "Audit" && s.Observations.Abandoned != 1 || which == "Authorize" && (s.Abandoned != 1 || s.AbandonedTotal != 1) {
				t.Fatalf("after Close %+v", s)
			}
			close(gate)
			for r.Stats().Callbacks.Running != 0 {
				runtime.Gosched()
			}
			if which == "Authorize" && st.calls.Load() != 0 {
				t.Fatal("a late allow was applied")
			}
		})
	}
}
