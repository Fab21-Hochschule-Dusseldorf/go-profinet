// SPDX-License-Identifier: MIT

package dcp

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/l2"
	"github.com/otfabric/go-profinet/vnet"
)

// TestSetRetransmissionIgnored: a retransmission of the Set in progress
// (same source and transaction ID) is ignored, not refused: the Set's
// one answer answers it.
func TestSetRetransmissionIgnored(t *testing.T) {
	st := newSpy()
	gate, entered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	st.misbeh.Store(func() { once.Do(func() { close(entered) }); <-gate })
	r, _, raw := newResponderClient(t, st)
	set := &Frame{FrameID: FrameIDGetSet, Service: ServiceSet, Type: TypeRequest, Xid: 9,
		Blocks: []Block{{ID: DeviceName, HasInfo: true, Info: 1, Data: []byte("new")}}}
	raw.send(t, devMAC, set)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(gate)
		t.Fatal("the Set did not reach the station")
	}
	before := r.Stats().Ignored
	raw.send(t, devMAC, set)
	waitFor(t, "the retransmission ignored", func() bool { return r.Stats().Ignored == before+1 })
	close(gate)
	_, f, ok := raw.recv(t, 2*time.Second)
	if !ok || f.Service != ServiceSet || f.Xid != 9 || f.Type != TypeResponseSuccess {
		t.Fatalf("answer %+v %v", f, ok)
	}
	if _, f, ok := raw.recv(t, 200*time.Millisecond); ok {
		t.Fatalf("a second answer %+v", f)
	}
	if st.calls.Load() != 1 {
		t.Fatalf("%d station calls", st.calls.Load())
	}
}

// lingerPort holds WriteFrame for a while after it sent a DCP Set
// answer, as a slow driver may: the requester has the answer meanwhile.
type lingerPort struct {
	l2.Port
	linger time.Duration
}

func (p lingerPort) WriteFrame(ctx context.Context, b []byte) error {
	err := p.Port.WriteFrame(ctx, b)
	off := 12
	if binary.BigEndian.Uint16(b[off:]) == 0x8100 {
		off += 4
	}
	if binary.BigEndian.Uint16(b[off:]) == 0x8892 && binary.BigEndian.Uint16(b[off+2:]) == uint16(FrameIDGetSet) {
		time.Sleep(p.linger)
	}
	return err
}

// TestSetsInSequence: a requester that sends its next Set as soon as it
// has the answer to the previous one finds no Set in progress, even
// while the responder's send of that answer has not returned yet.
func TestSetsInSequence(t *testing.T) {
	n, c, _ := newClientEnv(t, ClientOptions{Timeout: time.Second})
	ep, err := n.NewEndpoint(vnet.EndpointConfig{MAC: devMAC})
	if err != nil {
		t.Fatal(err)
	}
	m := l2.NewMux(lingerPort{Port: ep, linger: 200 * time.Millisecond})
	t.Cleanup(func() { _ = m.Close() })
	r, err := NewResponder(m, newSpy(), ResponderOptions{NoResponseDelay: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	ctx := context.Background()
	for i := range 3 {
		if err := c.Signal(ctx, devMAC); err != nil {
			t.Fatalf("Signal %d: %v", i, err)
		}
	}
}
