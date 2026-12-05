// SPDX-License-Identifier: MIT

package dcp

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/ethernet"
	"github.com/otfabric/go-profinet/l2"
	"github.com/otfabric/go-profinet/vnet"
)

// allowEnv is one station whose responder audits every Set block it
// receives, and a requester with the given options.
type allowEnv struct {
	client  *Client
	station *fakeStation
	mac     ethernet.MAC
	mu      sync.Mutex
	audited []AuditEvent
	r       *Responder
}

func (e *allowEnv) sets() int {
	<-e.r.audits.Drained()
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, a := range e.audited {
		if a.Service == ServiceSet {
			n++
		}
	}
	return n
}

func newAllowEnv(t *testing.T, opts ClientOptions) *allowEnv {
	t.Helper()
	net := vnet.New(11)
	t.Cleanup(func() { _ = net.Close() })
	mk := func(i byte) *l2.Mux {
		ep, err := net.NewEndpoint(vnet.EndpointConfig{MAC: ethernet.MAC{2, 0, 0, 0, 1, i}})
		if err != nil {
			t.Fatal(err)
		}
		m := l2.NewMux(ep)
		t.Cleanup(func() { _ = m.Close() })
		return m
	}
	e := &allowEnv{station: &fakeStation{id: Identity{NameOfStation: "dev-a", VendorID: 0x1234, DeviceID: 0x10, Role: RoleIODevice,
		IP: IPSuite{Addr: netip.MustParseAddr("192.168.0.10"), Mask: netip.MustParseAddr("255.255.255.0"), Gateway: netip.MustParseAddr("0.0.0.0")}, IPInfo: IPInfoSet}}}
	dm := mk(2)
	r, err := NewResponder(dm, e.station, ResponderOptions{NoResponseDelay: true, Policy: Policy{Audit: func(a AuditEvent) {
		e.mu.Lock()
		e.audited = append(e.audited, a)
		e.mu.Unlock()
	}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	e.r = r
	e.mac = dm.HardwareAddr()
	if opts.Timeout == 0 {
		opts.Timeout = 200 * time.Millisecond
	}
	if e.client, err = NewClient(mk(1), opts); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.client.Close() })
	return e
}

// refusals records SetRefusal facts.
type refusals struct {
	mu  sync.Mutex
	all []SetRefusal
}

func (r *refusals) add(f SetRefusal) {
	r.mu.Lock()
	r.all = append(r.all, f)
	r.mu.Unlock()
}

func (r *refusals) list() []SetRefusal {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]SetRefusal(nil), r.all...)
}

// textLog keeps formatted lines.
type textLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *textLog) add(lv, f string, a []any) {
	l.mu.Lock()
	l.lines = append(l.lines, lv+" "+fmt.Sprintf(f, a...))
	l.mu.Unlock()
}
func (l *textLog) Debugf(f string, a ...any) { l.add("DEBUG", f, a) }
func (l *textLog) Infof(f string, a ...any)  { l.add("INFO", f, a) }
func (l *textLog) Warnf(f string, a ...any)  { l.add("WARN", f, a) }
func (l *textLog) Errorf(f string, a ...any) { l.add("ERROR", f, a) }

func (l *textLog) has(sub string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.lines {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

func TestSetAllowlist(t *testing.T) {
	var rec refusals
	log := &textLog{}
	allowed := &SetAllowlist{Blocks: []BlockID{DeviceName, CtrlSignal}, Refused: rec.add}
	e := newAllowEnv(t, ClientOptions{Allowed: allowed, Logger: log})
	// NewClient keeps a copy: a later change of the application's value
	// changes nothing.
	allowed.Blocks[1] = IPParameter
	ctx := context.Background()
	if err := e.client.SetName(ctx, e.mac, "renamed", false); err != nil {
		t.Fatal(err)
	}
	if err := e.client.Signal(ctx, e.mac); err != nil {
		t.Fatal(err)
	}
	// The transaction brackets are never checked.
	if err := e.client.Set(ctx, e.mac, SetBlock{ID: CtrlStart}, SetBlock{ID: DeviceName, Data: []byte("again")}, SetBlock{ID: CtrlStop}); err != nil {
		t.Fatal(err)
	}
	before := e.sets()
	suite := IPSuite{Addr: netip.MustParseAddr("10.0.0.1"), Mask: netip.MustParseAddr("255.0.0.0"), Gateway: netip.MustParseAddr("0.0.0.0")}
	dhcp := DHCPParameter{Code: 61, Data: []byte{0}}
	refused := []struct {
		name  string
		block BlockID
		qual  uint16
		call  func() error
	}{
		{"SetIP", IPParameter, QualifierPermanent, func() error { return e.client.SetIP(ctx, e.mac, suite, true) }},
		{"SetDHCP", DHCPClientID, QualifierTemporary, func() error { return e.client.SetDHCP(ctx, e.mac, dhcp, false) }},
		{"ResetToFactory", CtrlReset, ResetCommunication, func() error { return e.client.ResetToFactory(ctx, e.mac, ResetCommunication) }},
		// One block outside the list refuses the whole request.
		{"name and IP", IPParameter, 0, func() error {
			return e.client.Set(ctx, e.mac, SetBlock{ID: DeviceName, Data: []byte("x")}, SetBlock{ID: IPParameter, Data: AppendIPSuite(nil, suite)})
		}},
		{"FactoryReset", CtrlFactory, 0, func() error { return e.client.Set(ctx, e.mac, SetBlock{ID: CtrlFactory}) }},
	}
	for i, c := range refused {
		err := c.call()
		var na *NotAllowedError
		if !errors.As(err, &na) || na.Block != c.block || !errors.Is(err, profinet.ErrNotAllowed) || errors.Is(err, profinet.ErrRejected) {
			t.Fatalf("%s: err %v", c.name, err)
		}
		if !strings.Contains(err.Error(), c.block.String()) {
			t.Errorf("%s: error %q does not name the block", c.name, err)
		}
		got := rec.list()
		if len(got) != i+1 {
			t.Fatalf("%s: %d facts", c.name, len(got))
		}
		f := got[i]
		if f.Dst != e.mac || f.Block != c.block || f.Qualifier != c.qual || !errors.Is(f.Err, profinet.ErrNotAllowed) || f.Time.IsZero() {
			t.Fatalf("%s: fact %+v", c.name, f)
		}
		if e.client.Allows(c.block) {
			t.Errorf("Allows(%s) true", c.block)
		}
	}
	// Nothing reached the device.
	time.Sleep(50 * time.Millisecond)
	if n := e.sets(); n != before {
		t.Fatalf("the device received %d Set blocks after the refusals", n-before)
	}
	if id := e.station.Identity(); id.NameOfStation != "again" || id.IP.Addr != netip.MustParseAddr("192.168.0.10") || len(e.station.resets) != 0 {
		t.Fatalf("station %+v", id)
	}
	for _, b := range []BlockID{DeviceName, CtrlSignal, CtrlStart, CtrlStop} {
		if !e.client.Allows(b) {
			t.Errorf("Allows(%s) false", b)
		}
	}
	waitFor(t, "log line", func() bool { return log.has("WARN dcp: set not allowed dst=" + e.mac.String() + " block=IP/Parameter") })
	// Identify and Get are not covered.
	if _, err := e.client.GetIdentity(ctx, e.mac); err != nil {
		t.Fatal(err)
	}
	if _, err := e.client.IdentifyName(ctx, "again", time.Second); err != nil {
		t.Fatal(err)
	}
}

// TestSetAllowlistEmpty: an allow-list without blocks allows no Set; nil
// allows every one.
func TestSetAllowlistEmpty(t *testing.T) {
	e := newAllowEnv(t, ClientOptions{Allowed: &SetAllowlist{}})
	ctx := context.Background()
	for _, b := range []BlockID{DeviceName, IPParameter, CtrlSignal, CtrlReset, DHCPControl} {
		if e.client.Allows(b) {
			t.Errorf("Allows(%s)", b)
		}
	}
	if err := e.client.Signal(ctx, e.mac); !errors.Is(err, profinet.ErrNotAllowed) {
		t.Fatalf("err %v", err)
	}
	if n := e.sets(); n != 0 {
		t.Fatalf("%d Set blocks reached the device", n)
	}
	open := newAllowEnv(t, ClientOptions{})
	for _, b := range []BlockID{DeviceName, IPParameter, CtrlSignal, CtrlReset, NewBlockID(OptionDHCP, 77)} {
		if !open.client.Allows(b) {
			t.Errorf("without an allow-list: Allows(%s) false", b)
		}
	}
	if err := open.client.Signal(ctx, open.mac); err != nil {
		t.Fatal(err)
	}
}

// TestSetAllowlistRefusedFails: a Refused callback that panics or ends its
// goroutine is logged; the refusal stands and the client goes on.
func TestSetAllowlistRefusedFails(t *testing.T) {
	for name, f := range map[string]func(SetRefusal){
		"panic":  func(SetRefusal) { panic("refused panics") },
		"goexit": func(SetRefusal) { runtime.Goexit() },
	} {
		t.Run(name, func(t *testing.T) {
			log := &textLog{}
			e := newAllowEnv(t, ClientOptions{Logger: log, Allowed: &SetAllowlist{Blocks: []BlockID{CtrlSignal}, Refused: f}})
			ctx := context.Background()
			if err := e.client.SetName(ctx, e.mac, "x", false); !errors.Is(err, profinet.ErrNotAllowed) {
				t.Fatalf("err %v", err)
			}
			// The client logs through a lane of its own.
			waitFor(t, "the failure logged", func() bool { return log.has("dcp: SetAllowlist.Refused failed") })
			if err := e.client.Signal(ctx, e.mac); err != nil {
				t.Fatal(err)
			}
		})
	}
}
