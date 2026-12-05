// SPDX-License-Identifier: MIT

package dcp

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/ethernet"
)

// TestSetRefusedWhileAnotherRuns: a Set from a second requester that
// arrives while the Set of the first one waits for its decision is
// refused at once with resource error for every block, counted and
// audited, and changes nothing; the first Set then completes and is
// applied, and the second requester's next Set is accepted.
func TestSetRefusedWhileAnotherRuns(t *testing.T) {
	gate, entered := make(chan struct{}), make(chan struct{})
	var enter, release sync.Once
	open := func() { release.Do(func() { close(gate) }) }
	t.Cleanup(open)
	var log auditLog
	e := newTxEnv(t, ResponderOptions{Policy: Policy{
		Authorize: func(ctx context.Context, req SetRequest) error {
			enter.Do(func() { close(entered) })
			select {
			case <-gate:
			case <-ctx.Done():
			}
			return nil
		},
		Audit: log.add,
	}})
	e.a.send(t, devMAC, &Frame{FrameID: FrameIDGetSet, Service: ServiceSet, Type: TypeRequest, Xid: 1, Blocks: []Block{nameBlock("plant-a")}})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first Set did not reach its decision")
	}

	resp := e.call(t, e.b, ServiceSet, 2, nameBlock("plant-b"), txStop)
	if got := blockErrors(t, resp); !slices.Equal(got, []BlockError{BlockErrorResource, BlockErrorResource}) {
		t.Fatalf("second requester %v", got)
	}
	if s := e.r.Stats(); s.Refused != 2 {
		t.Fatalf("refused %d, want 2", s.Refused)
	}
	if got := e.st.Identity().NameOfStation; got == "plant-b" {
		t.Fatal("refused Set applied")
	}

	open()
	_, first, ok := e.a.recv(t, 2*time.Second)
	if !ok || first.Service != ServiceSet || first.Xid != 1 {
		t.Fatalf("first Set answer %+v %v", first, ok)
	}
	if got := blockErrors(t, first); !slices.Equal(got, []BlockError{BlockErrorNone}) {
		t.Fatalf("first Set %v", got)
	}
	if got := e.st.Identity().NameOfStation; got != "plant-a" {
		t.Fatalf("name %q, want plant-a", got)
	}
	if got := blockErrors(t, e.call(t, e.b, ServiceSet, 3, nameBlock("plant-b"))); !slices.Equal(got, []BlockError{BlockErrorNone}) {
		t.Fatalf("second requester afterwards %v", got)
	}

	<-e.r.audits.Drained()
	if obs := e.r.Stats().Callbacks.Observations; obs.Dropped != 0 {
		t.Fatalf("%d audit events dropped", obs.Dropped)
	}
	var refused []BlockID
	for _, ev := range log.events() {
		if ev.Outcome == AuditRefused {
			if ev.Source != (ethernet.MAC{2, 0, 0, 0, 0, 0xB2}) || ev.Error != BlockErrorResource {
				t.Fatalf("refused event %+v", ev)
			}
			refused = append(refused, ev.Block)
		}
	}
	if !slices.Equal(refused, []BlockID{DeviceName, CtrlStop}) {
		t.Fatalf("refused events for %v", refused)
	}
}
