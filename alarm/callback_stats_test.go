// SPDX-License-Identifier: MIT

package alarm

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/pnio"
	"github.com/otfabric/go-profinet/vnet"
)

// TestCallbackStats: the OnData and OnErr calls that panic are counted,
// and Close does not wait for a blocked one beyond its bound: it is
// counted as abandoned.
func TestCallbackStats(t *testing.T) {
	n := vnet.New(9)
	t.Cleanup(func() { _ = n.Close() })
	a, b := newSide(t, n, 0xA), newSide(t, n, 0xB)
	gate, entered := make(chan struct{}), make(chan struct{})
	defer close(gate)
	var once sync.Once
	calls := 0
	eb := b.open(t, EndpointConfig{High: true, LocalRef: 2, RemoteRef: 1, RemoteMAC: a.mac, Timeout: 200 * time.Millisecond, Retries: 3,
		OnData: func([]byte) {
			calls++
			if calls == 1 {
				panic("application")
			}
			once.Do(func() { close(entered) })
			<-gate
		}})
	ea := a.open(t, EndpointConfig{High: true, LocalRef: 1, RemoteRef: 2, RemoteMAC: b.mac, Timeout: 200 * time.Millisecond, Retries: 3})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, v := range []string{"1", "2"} {
		if err := ea.Send(ctx, []byte(v)); err != nil {
			t.Fatalf("send %s: %v", v, err)
		}
	}
	<-entered
	if s := eb.Stats(); s.Failed != 1 {
		t.Fatalf("stats %+v", s)
	}
	done := make(chan struct{})
	go func() { eb.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close waits for OnData")
	}
	if s := eb.Stats(); s.Abandoned != 1 {
		t.Fatalf("stats %+v", s)
	}
	_ = pnio.Status{}
}
