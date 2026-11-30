// SPDX-License-Identifier: MIT

package dcp

import (
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"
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
	_, c, _ := newResponderClient(t, st, ResponderOptions{Policy: Policy{ReadOnly: true, Audit: audit.add}})
	if err := c.SetName(context.Background(), devMAC, "new", true); !isBlockError(err, BlockErrorSetNotPossible) {
		t.Fatalf("set name: %v", err)
	}
	ev := audit.events()
	if len(ev) != 1 || ev[0].Outcome != AuditReadOnly {
		t.Fatalf("audit %+v", ev)
	}
}
