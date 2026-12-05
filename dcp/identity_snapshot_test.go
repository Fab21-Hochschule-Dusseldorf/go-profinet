// SPDX-License-Identifier: MIT

package dcp

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/ethernet"
	"github.com/otfabric/go-profinet/internal/hook"
	"github.com/otfabric/go-profinet/l2"
	"github.com/otfabric/go-profinet/vnet"
)

// panicStation is a station whose Identity panics once armed.
type panicStation struct {
	*gatedStation
	panics bool
}

func (s *panicStation) Identity() Identity {
	if s.panics && s.blocked.Load() {
		s.calls.Add(1)
		panic("identity")
	}
	return s.gatedStation.Identity()
}

// snapshotEnv runs a responder for st and returns it with a client and a
// raw peer on the same network.
func snapshotEnv(t *testing.T, st Station) (*Responder, *Client, *rawDev) {
	t.Helper()
	n := vnet.New(13)
	t.Cleanup(func() { _ = n.Close() })
	ep, err := n.NewEndpoint(vnet.EndpointConfig{MAC: devMAC})
	if err != nil {
		t.Fatal(err)
	}
	m := l2.NewMux(ep)
	t.Cleanup(func() { _ = m.Close() })
	cep, err := n.NewEndpoint(vnet.EndpointConfig{MAC: clientMAC})
	if err != nil {
		t.Fatal(err)
	}
	cm := l2.NewMux(cep)
	t.Cleanup(func() { _ = cm.Close() })
	c, err := NewClient(cm, ClientOptions{Timeout: 300 * time.Millisecond, Retries: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	raw := newRaw(t, n, ethernet.MAC{2, 0, 0, 0, 0, 0x33})
	r, err := NewResponder(m, st, ResponderOptions{NoResponseDelay: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r, c, raw
}

func gated() *gatedStation {
	return &gatedStation{fakeStation: testStation(), release: make(chan struct{})}
}

// TestIdentitySnapshotFollowsSet: the responder takes the identity again
// after a Set, before it answers it, so an Identify sent on the answer
// finds the new name.
func TestIdentitySnapshotFollowsSet(t *testing.T) {
	_, c, _ := snapshotEnv(t, gated())
	ctx := context.Background()
	if err := c.SetName(ctx, devMAC, "renamed", false); err != nil {
		t.Fatal(err)
	}
	if id, err := c.IdentifyName(ctx, "renamed", time.Second); err != nil || id.MAC != devMAC {
		t.Fatalf("%+v %v", id, err)
	}
}

// TestSetIdentity: SetIdentity replaces what Identify, Get and Hello
// answer with, and keeps a copy of it.
func TestSetIdentity(t *testing.T) {
	st := gated()
	r, c, raw := snapshotEnv(t, st)
	t.Cleanup(func() { close(st.release) })
	st.blocked.Store(true)
	id := testStation().id
	id.NameOfStation = "other"
	id.DHCP = []DHCPParameter{{Code: 12, Data: []byte("host")}}
	r.SetIdentity(id)
	id.DHCP[0].Data[0] = 'X'
	ctx := context.Background()
	if got, err := c.IdentifyName(ctx, "other", time.Second); err != nil || got.MAC != devMAC || len(got.DHCP) != 1 || string(got.DHCP[0].Data) != "host" {
		t.Fatalf("Identify: %+v %v", got, err)
	}
	if got, err := c.GetIdentity(ctx, devMAC); err != nil || got.NameOfStation != "other" {
		t.Fatalf("Get: %+v %v", got, err)
	}
	if err := r.StartHello(HelloOptions{Count: 1, Interval: MinHelloInterval}); err != nil {
		t.Fatal(err)
	}
	_, f, _, ok := recvHello(t, raw, 2*time.Second)
	if !ok {
		t.Fatal("no Hello")
	}
	got, err := ParseIdentity(devMAC, f.Blocks)
	if err != nil || got.NameOfStation != "other" {
		t.Fatalf("Hello: %+v %v", got, err)
	}
	if n := st.calls.Load(); n != 0 {
		t.Fatalf("Identity called %d times", n)
	}
}

// TestIdentityFailureKeepsSnapshot: an Identity that panics after a Set
// leaves the snapshot as it was, and is counted.
func TestIdentityFailureKeepsSnapshot(t *testing.T) {
	st := &panicStation{gatedStation: gated(), panics: true}
	r, c, _ := snapshotEnv(t, st)
	st.blocked.Store(true)
	ctx := context.Background()
	if err := c.SetName(ctx, devMAC, "renamed", false); err != nil {
		t.Fatal(err)
	}
	if s := r.Stats(); s.IdentityFailed != 1 || st.calls.Load() != 1 {
		t.Fatalf("stats %+v", s)
	}
	if id, err := c.IdentifyName(ctx, "dev", time.Second); err != nil || id.MAC != devMAC {
		t.Fatalf("%+v %v", id, err)
	}
}

// TestIdentityAbandonedOnClose: Close stops waiting for an Identity
// that does not return after a Set; it is counted.
func TestIdentityAbandonedOnClose(t *testing.T) {
	st := gated()
	r, c, _ := snapshotEnv(t, st)
	defer close(st.release)
	st.blocked.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.SetName(ctx, devMAC, "renamed", false) }()
	waitFor(t, "the Identity call after the Set", func() bool { return st.calls.Load() == 1 })
	_ = r.Close()
	cancel()
	// The Set ends either way: answered, or not once Close ran.
	t.Logf("Set: %v", <-done)
	if s := r.Stats(); s.IdentityFailed != 1 {
		t.Fatalf("stats %+v", s)
	}
}

// TestLiveIdentity: a responder with the library's own identity function
// answers with it and does not take the station's identity after a Set.
func TestLiveIdentity(t *testing.T) {
	st := gated()
	r, c, _ := snapshotEnv(t, st)
	t.Cleanup(func() { close(st.release) })
	hook.DCPLiveIdentity(r, func() Identity {
		id := st.fakeStation.Identity()
		id.Alias = "live"
		return id
	})
	st.blocked.Store(true)
	ctx := context.Background()
	if err := c.SetName(ctx, devMAC, "renamed", false); err != nil {
		t.Fatal(err)
	}
	ids, err := c.Identify(ctx, FilterAlias("live"), IdentifyOptions{Wait: time.Second, Max: 1})
	if err != nil || len(ids) != 1 || ids[0].NameOfStation != "renamed" {
		t.Fatalf("%+v %v", ids, err)
	}
	if n, s := st.calls.Load(), r.Stats(); n != 0 || s.IdentityFailed != 0 {
		t.Fatalf("%d calls, stats %+v", n, s)
	}
}

func TestCloneIdentity(t *testing.T) {
	id := Identity{NameOfStation: "a", DHCP: []DHCPParameter{{Code: 61, Data: []byte{1}}}, Options: []BlockID{IPMAC},
		IP: IPSuite{Addr: netip.MustParseAddr("10.0.0.1")}}
	c := cloneIdentity(id)
	c.DHCP[0].Data[0], c.Options[0] = 2, DeviceName
	if id.DHCP[0].Data[0] != 1 || id.Options[0] != IPMAC || c.NameOfStation != "a" || c.IP != id.IP {
		t.Fatalf("%+v %+v", id, c)
	}
	if e := cloneIdentity(Identity{}); e.DHCP != nil || e.Options != nil {
		t.Fatalf("%+v", e)
	}
}
