// SPDX-License-Identifier: MIT

package rpc

import (
	"context"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
)

// packetsOf receives n packets and returns them by type.
func packetsOf(t *testing.T, peer *memConn, n int) map[PacketType][]byte {
	t.Helper()
	got := map[PacketType][]byte{}
	for range n {
		h, body, _, ok := peer.recv(5 * time.Second)
		if !ok {
			t.Fatalf("%d of %d packets: %v", len(got), n, got)
		}
		got[h.Type] = body
	}
	return got
}

// TestServerCancel (C1): a client's CL-RPC cancel ends the context of its
// call. A call still waiting for a worker is answered with a FAULT
// (StatusFaultCancel) and never runs; a running one sees its context end
// and is answered with what its handler returns.
func TestServerCancel(t *testing.T) {
	entered := make(chan struct{}, 1)
	var calls atomic.Int32
	s, _, peer := memServer(t, ServerOptions{Workers: 1}, func(ctx context.Context, r *Request) ([]byte, error) {
		calls.Add(1)
		entered <- struct{}{}
		<-ctx.Done()
		if !errors.Is(context.Cause(ctx), errCallCancelled) {
			return nil, errors.New("not cancelled by the client")
		}
		return []byte("ended"), nil
	})
	addr := s.LocalAddr()
	running, queued := NewRandomUUID(), NewRandomUUID()
	peer.sendPkt(addr, reqHeader(running, 1), []byte("a"))
	<-entered
	peer.sendPkt(addr, reqHeader(queued, 1), []byte("b"))
	waitFor(t, "the second call queued", func() bool { return s.Stats().Requests == 2 })

	cancel := func(act UUID) {
		h := reqHeader(act, 1)
		h.Type = TypeCancel
		peer.sendPkt(addr, h, nil)
	}
	cancel(queued)
	got := packetsOf(t, peer, 2)
	if _, ok := got[TypeCancelAck]; !ok {
		t.Fatalf("no cancel ack: %v", got)
	}
	if b, ok := got[TypeFault]; !ok || binary.LittleEndian.Uint32(b) != StatusFaultCancel {
		t.Fatalf("queued call: %v", got)
	}

	cancel(running)
	got = packetsOf(t, peer, 2)
	if _, ok := got[TypeCancelAck]; !ok {
		t.Fatalf("no cancel ack: %v", got)
	}
	if b, ok := got[TypeResponse]; !ok || string(b) != "ended" {
		t.Fatalf("running call: %v", got)
	}
	if calls.Load() != 1 {
		t.Fatalf("%d handler calls, want 1", calls.Load())
	}

	// A cancel of a call that is done, or of an unknown activity, is
	// acknowledged and changes nothing.
	cancel(running)
	expect(t, peer, TypeCancelAck)
	cancel(NewRandomUUID())
	expect(t, peer, TypeCancelAck)
	if st := s.Stats(); st.Cancelled != 2 || st.Busy != 0 {
		t.Fatalf("stats %+v", st)
	}
	f := &Fault{Status: StatusFaultCancel}
	if f.Error() != "rpc: fault 0x1C00000D (call cancelled)" || !errors.Is(f, profinet.ErrRejected) {
		t.Fatalf("fault %q", f.Error())
	}
}

// TestServerWorkerWaitBounded (C5): a call that finds no worker waits at
// most HandlerTimeout and is then rejected with StatusServerTooBusy; the
// worker serves the next call once its handler returns.
func TestServerWorkerWaitBounded(t *testing.T) {
	entered, release := make(chan struct{}, 1), make(chan struct{})
	s, _, peer := memServer(t, ServerOptions{Workers: 1, HandlerTimeout: 100 * time.Millisecond}, func(ctx context.Context, r *Request) ([]byte, error) {
		if string(r.Body) == "hold" {
			entered <- struct{}{}
			<-release // ignores its context
		}
		return r.Body, nil
	})
	addr := s.LocalAddr()
	holder, waiter := NewRandomUUID(), NewRandomUUID()
	peer.sendPkt(addr, reqHeader(holder, 1), []byte("hold"))
	<-entered
	peer.sendPkt(addr, reqHeader(waiter, 1), []byte("w"))
	_, body, _ := expect(t, peer, TypeReject)
	if binary.LittleEndian.Uint32(body) != StatusServerTooBusy {
		t.Fatalf("status %x", body)
	}
	if st := s.Stats(); st.Busy != 1 || st.Cancelled != 0 {
		t.Fatalf("stats %+v", st)
	}
	close(release)
	if _, b, _ := expect(t, peer, TypeResponse); string(b) != "hold" {
		t.Fatalf("body %q", b)
	}
	peer.sendPkt(addr, reqHeader(waiter, 2), []byte("w"))
	if _, b, _ := expect(t, peer, TypeResponse); string(b) != "w" {
		t.Fatalf("body %q", b)
	}
}
