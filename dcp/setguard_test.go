// SPDX-License-Identifier: MIT

package dcp

import (
	"context"
	"encoding/binary"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/otfabric/go-profinet/ethernet"
	"github.com/otfabric/go-profinet/l2"
	"github.com/otfabric/go-profinet/vnet"
)

// guardStation is a spyStation that implements SetGuard.
type guardStation struct {
	*spyStation
	reject atomic.Bool
	asked  atomic.Int32
}

func (g *guardStation) RejectSets() bool {
	g.asked.Add(1)
	return g.reject.Load()
}

// TestSetGuardRejects: while the station rejects Sets, every Set block
// but Signal, the transaction brackets included, is refused with "SET not
// possible by local reasons" before Authorize and the station see it, and
// audited as rejected by an AR; Signal and Get work. Once it no longer
// rejects, a Set is applied.
func TestSetGuardRejects(t *testing.T) {
	st := &guardStation{spyStation: newSpy()}
	st.reject.Store(true)
	audit := &auditLog{}
	var authorized atomic.Int32
	allow := func(context.Context, SetRequest) error { authorized.Add(1); return nil }
	r, c, _ := newResponderClient(t, st, ResponderOptions{Policy: Policy{Authorize: allow, Audit: audit.add}})
	ctx := context.Background()

	if err := c.SetName(ctx, devMAC, "new", true); !isBlockError(err, BlockErrorSetNotPossible) {
		t.Fatalf("set name: %v", err)
	}
	if err := c.SetIP(ctx, devMAC, IPSuite{}, false); !isBlockError(err, BlockErrorSetNotPossible) {
		t.Fatalf("set ip: %v", err)
	}
	if err := c.ResetToFactory(ctx, devMAC, ResetCommunication); !isBlockError(err, BlockErrorSetNotPossible) {
		t.Fatalf("reset: %v", err)
	}
	// The brackets are refused as well; the Signal between them is not.
	if err := c.Set(ctx, devMAC, SetBlock{ID: CtrlStart}, SetBlock{ID: CtrlSignal, Data: binary.BigEndian.AppendUint16(nil, SignalFlashOnce)}, SetBlock{ID: CtrlStop}); !isBlockError(err, BlockErrorSetNotPossible) {
		t.Fatalf("bracketed signal: %v", err)
	}
	if err := c.Signal(ctx, devMAC); err != nil {
		t.Fatalf("signal: %v", err)
	}
	if st.calls.Load() != 2 || authorized.Load() != 2 {
		t.Fatalf("%d station calls, %d decisions: only the two Signals", st.calls.Load(), authorized.Load())
	}
	if id, err := c.GetIdentity(ctx, devMAC); err != nil || id.NameOfStation != "dev" {
		t.Fatalf("get %+v %v", id, err)
	}
	rejected := 0
	<-r.audits.Drained()
	for _, e := range audit.events() {
		switch e.Outcome {
		case AuditRejectedByAR:
			if e.Error != BlockErrorSetNotPossible || e.Block == CtrlSignal {
				t.Fatalf("audit %+v", e)
			}
			rejected++
		case AuditApplied:
			if e.Block != CtrlSignal {
				t.Fatalf("audit %+v", e)
			}
		default:
			t.Fatalf("audit %+v", e)
		}
	}
	// Name, IP and reset are audited; the refused brackets are counted but
	// not audited, as before.
	if rejected != 3 || r.Stats().Refused != 5 {
		t.Fatalf("audited %d, refused %d", rejected, r.Stats().Refused)
	}
	if st.asked.Load() != 5 {
		t.Fatalf("asked %d times, once per Set request", st.asked.Load())
	}

	st.reject.Store(false)
	if err := c.SetName(ctx, devMAC, "new", true); err != nil {
		t.Fatalf("set name after: %v", err)
	}
	if st.Identity().NameOfStation != "new" {
		t.Fatal("name not set")
	}
	if AuditRejectedByAR.String() != "rejected-by-ar" {
		t.Fatal(AuditRejectedByAR.String())
	}
}

// TestSetGuardReadOnlyFirst: the read-only mode is checked first and
// names its own outcome.
func TestSetGuardReadOnlyFirst(t *testing.T) {
	st := &guardStation{spyStation: newSpy()}
	st.reject.Store(true)
	audit := &auditLog{}
	r, c, _ := newResponderClient(t, st, ResponderOptions{Policy: Policy{ReadOnly: true, Audit: audit.add}})
	if err := c.SetName(context.Background(), devMAC, "new", true); !isBlockError(err, BlockErrorSetNotPossible) {
		t.Fatalf("set name: %v", err)
	}
	<-r.audits.Drained()
	ev := audit.events()
	if len(ev) != 1 || ev[0].Outcome != AuditReadOnly {
		t.Fatalf("audit %+v", ev)
	}
}

// guardFake is the transaction tests' fakeStation with a SetGuard.
type guardFake struct {
	*fakeStation
	reject atomic.Bool
}

func (g *guardFake) RejectSets() bool { return g.reject.Load() }

func newGuardTxEnv(t *testing.T) (*txEnv, *guardFake) {
	t.Helper()
	n := vnet.New(5)
	t.Cleanup(func() { _ = n.Close() })
	ep, err := n.NewEndpoint(vnet.EndpointConfig{MAC: devMAC})
	if err != nil {
		t.Fatal(err)
	}
	m := l2.NewMux(ep)
	t.Cleanup(func() { _ = m.Close() })
	st := &guardFake{fakeStation: testStation()}
	r, err := NewResponder(m, st, ResponderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return &txEnv{r: r, st: st.fakeStation,
		a: newRaw(t, n, ethernet.MAC{2, 0, 0, 0, 0, 0xA1}),
		b: newRaw(t, n, ethernet.MAC{2, 0, 0, 0, 0, 0xB2})}, st
}

// TestSetGuardRefusedStartHoldsNothing: a Start Transaction refused while
// the station rejects Sets opens no transaction. Another requester's
// Signal is answered at once, and its Set is applied as soon as the
// station accepts Sets again, not 3 s after the refused Start.
func TestSetGuardRefusedStartHoldsNothing(t *testing.T) {
	e, st := newGuardTxEnv(t)
	st.reject.Store(true)
	if got := blockErrors(t, e.call(t, e.a, ServiceSet, 1, txStart)); !slices.Equal(got, []BlockError{BlockErrorSetNotPossible}) {
		t.Fatalf("start %v", got)
	}
	sig := Block{ID: CtrlSignal, HasInfo: true, Data: binary.BigEndian.AppendUint16(nil, SignalFlashOnce)}
	if got := blockErrors(t, e.call(t, e.b, ServiceSet, 2, sig)); !slices.Equal(got, []BlockError{BlockErrorNone}) {
		t.Fatalf("other requester's signal %v", got)
	}
	st.reject.Store(false)
	if got := blockErrors(t, e.call(t, e.b, ServiceSet, 3, nameBlock("plant-b"))); !slices.Equal(got, []BlockError{BlockErrorNone}) {
		t.Fatalf("other requester's set after the AR %v", got)
	}
	if got := e.st.Identity().NameOfStation; got != "plant-b" {
		t.Fatalf("name %q", got)
	}
}

// TestSetGuardRefusedStopEndsNothing: a transaction opened before the
// station rejected Sets is not ended by a refused End Transaction: other
// requesters' Sets are still answered with resource error, and the
// holder's accepted End Transaction ends it.
func TestSetGuardRefusedStopEndsNothing(t *testing.T) {
	e, st := newGuardTxEnv(t)
	if got := blockErrors(t, e.call(t, e.a, ServiceSet, 1, txStart)); !slices.Equal(got, []BlockError{BlockErrorNone}) {
		t.Fatalf("start %v", got)
	}
	st.reject.Store(true)
	if got := blockErrors(t, e.call(t, e.a, ServiceSet, 2, txStop)); !slices.Equal(got, []BlockError{BlockErrorSetNotPossible}) {
		t.Fatalf("stop while rejecting %v", got)
	}
	st.reject.Store(false)
	if got := blockErrors(t, e.call(t, e.b, ServiceSet, 3, nameBlock("plant-b"))); !slices.Equal(got, []BlockError{BlockErrorResource}) {
		t.Fatalf("other requester inside the transaction %v", got)
	}
	if got := blockErrors(t, e.call(t, e.a, ServiceSet, 4, txStop)); !slices.Equal(got, []BlockError{BlockErrorNone}) {
		t.Fatalf("stop %v", got)
	}
	if got := blockErrors(t, e.call(t, e.b, ServiceSet, 5, nameBlock("plant-b"))); !slices.Equal(got, []BlockError{BlockErrorNone}) {
		t.Fatalf("other requester after the transaction %v", got)
	}
}
