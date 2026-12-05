// SPDX-License-Identifier: MIT

package device

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/controller"
	"github.com/otfabric/go-profinet/pnio"
	"github.com/otfabric/go-profinet/rpc"
	"github.com/otfabric/go-profinet/store"
)

// readers returns the record clients of count peers, each at an address
// of its own (a source of its own), and the first peer.
func readers(n *tnet, d *Device, count int) ([]*controller.RecordClient, *peer) {
	rcs := make([]*controller.RecordClient, count)
	var first *peer
	for i := range rcs {
		p := n.peer(d, fmt.Sprintf("192.168.0.%d", 100+i), false)
		if first == nil {
			first = p
		}
		rcs[i] = p.rc
	}
	return rcs, first
}

// readAll reads userRecord with each client at once; the errors arrive on
// the returned channel.
func readAll(rcs []*controller.RecordClient, ar rpc.UUID) <-chan error {
	errs := make(chan error, len(rcs))
	for _, rc := range rcs {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), failSafe)
			defer cancel()
			_, err := rc.Read(ctx, ar, userRecord, 0)
			errs <- err
		}()
	}
	return errs
}

// TestApplicationBudget (C5): while a decision that ignores its context
// holds a source's reservation, a second request of that source is
// refused at once and other sources keep theirs. While decisions hold
// every reservation, a further Read, Write, PrmBegin and Connect are
// refused at once with the specification's status, and a Release, which
// runs no application code, is answered and ends its AR. The blocked
// reads end when their decisions return.
func TestApplicationBudget(t *testing.T) {
	entered, gate := make(chan struct{}, appWorkers), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(gate) })
	n := newNet(t)
	d, _ := n.device(nil, func(c *Config) {
		c.Authorize = func(_ context.Context, r Request) error {
			if r.Op == OpRead && r.Record.Index == userRecord.Index {
				entered <- struct{}{}
				<-gate
			}
			return nil
		}
	})
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	u := req.AR.ARUUID
	ctx, cancel := context.WithTimeout(context.Background(), failSafe)
	defer cancel()

	// One source holds its share.
	rcs, first := readers(n, d, appWorkers)
	reads := readAll(rcs[:1], u)
	<-entered
	// A second call of that source, on an RPC activity of its own.
	second := controller.NewRecordClient(first.cli, rcs[0].Addr(), d.ObjectUUID())
	_, err := second.Read(ctx, u, userRecord, 0)
	wantStatus(t, err, pnio.RWResourceBusy, 0)
	if d.budget.InUse() != perSource {
		t.Fatalf("%d reservations taken", d.budget.InUse())
	}

	// The other sources keep theirs, up to the budget.
	more := readAll(rcs[1:], u)
	for range appWorkers - 1 {
		<-entered
	}
	if d.budget.InUse() != appWorkers {
		t.Fatalf("%d reservations taken", d.budget.InUse())
	}
	_, err = p.rc.Read(ctx, u, userRecord, 0)
	wantStatus(t, err, pnio.RWResourceBusy, 0)
	if !errors.Is(err, profinet.ErrResourceExhausted) {
		t.Fatalf("read: %v", err)
	}
	wantStatus(t, p.rc.Write(ctx, u, userRecord, []byte{1}), pnio.RWResourceBusy, 0)
	wantStatus(t, p.control(req, pnio.BlockPrmBeginReq, pnio.CmdPrmBegin), pnio.Code1CMRPC, pnio.CMRPCOutOfMemory)
	q := n.peer(d, "192.168.0.3", true)
	_, err = q.connect(q.ioCAR())
	wantStatus(t, err, pnio.Code1CMRPC, pnio.CMRPCOutOfMemory)
	if got := d.Stats().Busy; got != 5 {
		t.Fatalf("busy %d, want 5", got)
	}

	// Another category keeps its capacity: the Release is answered.
	if err := p.release(req); err != nil {
		t.Fatal(err)
	}
	waitAR(t, d, u, ARStateClosed)

	once.Do(func() { close(gate) })
	// The AR closed while they were decided: a late allow refuses.
	wantStatus(t, <-reads, pnio.RWAccessDenied, 0)
	for range appWorkers - 1 {
		wantStatus(t, <-more, pnio.RWAccessDenied, 0)
	}
	eventually(t, failSafe, "the reservations given back", func() bool { return d.budget.InUse() == 0 })
}

// blockingReads is a Handler whose ReadRecord ignores its context and
// returns when its gate opens.
type blockingReads struct {
	NopHandler
	entered chan struct{}
	mu      sync.Mutex
	gate    chan struct{}
}

func (h *blockingReads) ReadRecord(context.Context, RecordRequest) ([]byte, error) {
	h.mu.Lock()
	g := h.gate
	h.mu.Unlock()
	h.entered <- struct{}{}
	<-g
	return []byte{1}, nil
}

// TestBlockedReadFailsWithinItsDeadline (C1, C6): a ReadRecord that does
// not return is abandoned at its request's deadline and the Read answered
// "read error"; it keeps its reservation until it returns, so repeated
// timeouts never hold more than the budget, and a Read beyond it is
// refused at once. Once they return, nothing stays taken, and the next
// round behaves the same.
func TestBlockedReadFailsWithinItsDeadline(t *testing.T) {
	h := &blockingReads{entered: make(chan struct{}, appWorkers)}
	n := newNet(t)
	d, _ := n.device(h, func(c *Config) { c.rpcTimeout = 300 * time.Millisecond })
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	u := req.AR.ARUUID
	rcs, _ := readers(n, d, appWorkers)
	ctx, cancel := context.WithTimeout(context.Background(), failSafe)
	defer cancel()
	for round := range 2 {
		gate := make(chan struct{})
		h.mu.Lock()
		h.gate = gate
		h.mu.Unlock()
		reads := readAll(rcs, u)
		for range appWorkers {
			wantStatus(t, <-reads, pnio.RWReadError, 0)
		}
		for range appWorkers {
			<-h.entered
		}
		st := d.Stats()
		if d.budget.InUse() != appWorkers || st.Callbacks.Abandoned != appWorkers {
			t.Fatalf("round %d: %d reservations, callbacks %+v", round, d.budget.InUse(), st.Callbacks)
		}
		_, err := p.rc.Read(ctx, u, userRecord, 0)
		wantStatus(t, err, pnio.RWResourceBusy, 0)
		close(gate)
		eventually(t, failSafe, "the abandoned reads returned", func() bool {
			return d.budget.InUse() == 0 && d.Stats().Callbacks.Running == 0
		})
		if st := d.Stats(); st.Callbacks.AbandonedTotal != uint64(appWorkers*(round+1)) || st.Busy != uint64(round+1) {
			t.Fatalf("round %d: %+v busy %d", round, st.Callbacks, st.Busy)
		}
	}
	// With the reservations back, a Read is served.
	h.mu.Lock()
	h.gate = make(chan struct{})
	close(h.gate)
	h.mu.Unlock()
	if b, err := p.rc.Read(ctx, u, userRecord, 0); err != nil || len(b) != 1 {
		t.Fatalf("read %v %v", b, err)
	}
}

// TestSourcePrefix: a request counts against its IPv4 address or the /64
// of its IPv6 address.
func TestSourcePrefix(t *testing.T) {
	for _, c := range []struct {
		addr net.Addr
		want string
	}{
		{&net.UDPAddr{IP: net.ParseIP("192.168.0.2"), Port: 1}, "192.168.0.2/32"},
		{&net.UDPAddr{IP: net.ParseIP("::ffff:192.168.0.2"), Port: 1}, "192.168.0.2/32"},
		{&net.UDPAddr{IP: net.ParseIP("2001:db8:1:2:3:4:5:6"), Port: 1}, "2001:db8:1:2::/64"},
		{&net.TCPAddr{IP: net.ParseIP("2001:db8:1:2:ff::1"), Port: 1}, "2001:db8:1:2::/64"},
		{&net.UnixAddr{Name: "x"}, "invalid Prefix"},
	} {
		if got := sourcePrefix(c.addr).String(); got != c.want {
			t.Errorf("%v: %s, want %s", c.addr, got, c.want)
		}
	}
}

// TestNoApplicationCodeNoReservation (C12): a device that runs no
// application code takes no reservation, so its request path is as before;
// any configured callback that runs on a request makes it take one;
// Events and Metrics, delivered on the observation goroutine, do not.
func TestNoApplicationCodeNoReservation(t *testing.T) {
	n := newNet(t)
	d, _ := n.device(nil)
	if d.appCode {
		t.Fatal("a device without callbacks reserves")
	}
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	ctx, cancel := context.WithTimeout(context.Background(), failSafe)
	defer cancel()
	if _, err := p.rc.Read(ctx, req.AR.ARUUID, controller.Record{Slot: 0, Subslot: 1, Index: pnio.IndexIM0}, 0); err != nil {
		t.Fatal(err)
	}
	if d.budget.InUse() != 0 || d.Stats().Busy != 0 {
		t.Fatal("a reservation taken")
	}
	for _, o := range []func(*Config){
		func(c *Config) { c.Handler = NopHandler{} },
		func(c *Config) { c.Authorize = allowAllAuthorizer },
		func(c *Config) { c.Store = store.NewMemory() },
	} {
		var c Config
		o(&c)
		if !(&Device{cfg: c}).needsBudget() {
			t.Fatalf("%+v reserves nothing", c)
		}
	}
	if (&Device{cfg: Config{Events: func(Event) {}, Metrics: profinet.NopMetrics{}}}).needsBudget() {
		t.Fatal("observations reserve")
	}
}
