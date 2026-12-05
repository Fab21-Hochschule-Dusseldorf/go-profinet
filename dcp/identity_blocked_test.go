// SPDX-License-Identifier: MIT

package dcp

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/ethernet"
	"github.com/otfabric/go-profinet/l2"
	"github.com/otfabric/go-profinet/vnet"
)

// gatedStation is a station whose Identity, once blocked is set, does
// not return until release is closed.
type gatedStation struct {
	*fakeStation
	blocked atomic.Bool
	calls   atomic.Int32
	release chan struct{}
}

func (s *gatedStation) Identity() Identity {
	if s.blocked.Load() {
		s.calls.Add(1)
		<-s.release
	}
	return s.fakeStation.Identity()
}

// TestBlockedIdentityDoesNotStallIdentify: Identify and Get are answered
// while the station's Identity does not return, for every requester; the
// responder does not call it to answer them.
func TestBlockedIdentityDoesNotStallIdentify(t *testing.T) {
	n := vnet.New(11)
	t.Cleanup(func() { _ = n.Close() })
	mux := func(mac ethernet.MAC) *l2.Mux {
		ep, err := n.NewEndpoint(vnet.EndpointConfig{MAC: mac})
		if err != nil {
			t.Fatal(err)
		}
		m := l2.NewMux(ep)
		t.Cleanup(func() { _ = m.Close() })
		return m
	}
	client := func(mac ethernet.MAC) *Client {
		c, err := NewClient(mux(mac), ClientOptions{Timeout: 300 * time.Millisecond, Retries: 2})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	st := &gatedStation{fakeStation: testStation(), release: make(chan struct{})}
	r, err := NewResponder(mux(devMAC), st, ResponderOptions{NoResponseDelay: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	a, b := client(ethernet.MAC{2, 0, 0, 0, 0, 0x31}), client(ethernet.MAC{2, 0, 0, 0, 0, 0x32})
	// Released before the responder closes (cleanups run last first).
	t.Cleanup(func() { close(st.release) })
	st.blocked.Store(true)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	type result struct {
		id  Identity
		err error
	}
	first := make(chan result, 1)
	go func() {
		id, err := a.IdentifyName(ctx, "dev", 2*time.Second)
		first <- result{id, err}
	}()
	id, err := b.IdentifyName(ctx, "dev", 2*time.Second)
	if err != nil || id.MAC != devMAC {
		t.Fatalf("requester B: Identify unanswered while the station's Identity blocks (%d calls): %v", st.calls.Load(), err)
	}
	if got := <-first; got.err != nil || got.id.MAC != devMAC {
		t.Fatalf("requester A: Identify unanswered while the station's Identity blocks (%d calls): %v", st.calls.Load(), got.err)
	}
	if got, err := b.GetIdentity(ctx, devMAC); err != nil || got.NameOfStation != "dev" {
		t.Fatalf("requester B: Get unanswered while the station's Identity blocks (%d calls): %+v %v", st.calls.Load(), got, err)
	}
	if c := st.calls.Load(); c != 0 {
		t.Fatalf("the responder called Identity %d times to answer", c)
	}
}
