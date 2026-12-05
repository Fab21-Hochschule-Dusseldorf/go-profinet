// SPDX-License-Identifier: MIT

package alarm

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/pnio"
	"github.com/otfabric/go-profinet/vnet"
)

// TestErrDoesNotHoldTheManager: an OnErr that blocks on an ERR PDU a
// peer sent holds only its own endpoint: another endpoint of the same
// Manager still gets its DATA acknowledged.
func TestErrDoesNotHoldTheManager(t *testing.T) {
	n := vnet.New(9)
	t.Cleanup(func() { _ = n.Close() })
	a, b := newSide(t, n, 0xA), newSide(t, n, 0xB)
	gate, entered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	x := b.open(t, EndpointConfig{High: true, LocalRef: 2, RemoteRef: 1, RemoteMAC: a.mac, Timeout: time.Second, Retries: 3,
		OnErr: func(pnio.Status) { once.Do(func() { close(entered) }); <-gate }})
	b.open(t, EndpointConfig{High: true, LocalRef: 4, RemoteRef: 3, RemoteMAC: a.mac, Timeout: time.Second, Retries: 3})
	ex := a.open(t, EndpointConfig{High: true, LocalRef: 1, RemoteRef: 2, RemoteMAC: b.mac, Timeout: time.Second, Retries: 3})
	ay := a.open(t, EndpointConfig{High: true, LocalRef: 3, RemoteRef: 4, RemoteMAC: b.mac, Timeout: 200 * time.Millisecond, Retries: 3})
	if err := ex.transmit(context.Background(), &PDU{Type: PDUErr, VarPart: []byte{0xCF, 0x81, 0xFD, 0x05}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("OnErr not called")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ay.Send(ctx, []byte("y")); err != nil {
		t.Fatalf("another endpoint while an OnErr blocks: %v", err)
	}
	close(gate)
	_ = x
}

// TestCallbackFailuresAreContained: an OnData and an OnErr that panic or
// end their goroutine do not end the process or the endpoint.
func TestCallbackFailuresAreContained(t *testing.T) {
	for name, fail := range map[string]func(){"panic": func() { panic("application") }, "goexit": runtime.Goexit} {
		t.Run(name, func(t *testing.T) {
			n := vnet.New(9)
			t.Cleanup(func() { _ = n.Close() })
			a, b := newSide(t, n, 0xA), newSide(t, n, 0xB)
			var data, errs atomic.Int32
			eb := b.open(t, EndpointConfig{High: true, LocalRef: 2, RemoteRef: 1, RemoteMAC: a.mac, Timeout: 200 * time.Millisecond, Retries: 3,
				OnData: func([]byte) {
					if data.Add(1) == 1 {
						fail()
					}
				},
				OnErr: func(pnio.Status) { errs.Add(1); fail() }})
			ea := a.open(t, EndpointConfig{High: true, LocalRef: 1, RemoteRef: 2, RemoteMAC: b.mac, Timeout: 200 * time.Millisecond, Retries: 3})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			for _, v := range []string{"1", "2"} {
				if err := ea.Send(ctx, []byte(v)); err != nil {
					t.Fatalf("send %s: %v", v, err)
				}
			}
			waitFor(t, "the second DATA", func() bool { return data.Load() == 2 })
			if err := ea.transmit(ctx, &PDU{Type: PDUErr, VarPart: []byte{0xCF, 0x81, 0xFD, 0x05}}); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "the ERR", func() bool { return errs.Load() == 1 })
			_ = eb
		})
	}
}
