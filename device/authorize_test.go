// SPDX-License-Identifier: MIT

package device

import (
	"context"
	"errors"
	"maps"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/controller"
	"github.com/otfabric/go-profinet/dcp"
	"github.com/otfabric/go-profinet/internal/guard"
	"github.com/otfabric/go-profinet/pnio"
	"github.com/otfabric/go-profinet/rpc"
	"github.com/otfabric/go-profinet/rt"
)

// spyHandler counts the record calls that reach the application.
type spyHandler struct {
	NopHandler
	reads, writes atomic.Int32
}

func (h *spyHandler) ReadRecord(ctx context.Context, r RecordRequest) ([]byte, error) {
	h.reads.Add(1)
	return []byte{1}, nil
}

func (h *spyHandler) WriteRecord(ctx context.Context, r RecordRequest, data []byte) error {
	h.writes.Add(1)
	return nil
}

// events collects the Events of a device.
type events struct {
	mu sync.Mutex
	ev []Event
}

func (e *events) add(ev Event) {
	e.mu.Lock()
	e.ev = append(e.ev, ev)
	e.mu.Unlock()
}

func (e *events) all() []Event {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.ev)
}

// policy builds a decision from a function of the operation alone.
func policy(f func(Request) error) Authorizer {
	return func(_ context.Context, r Request) error { return f(r) }
}

var errNo = errors.New("not allowed here")

// TestAuthorizeConnectRefused: a refused Connect gets CMRPC "state
// conflict", or the status of a *pnio.StatusError, creates no AR, and is
// reported as a decision and as a refused Connect from its source.
func TestAuthorizeConnectRefused(t *testing.T) {
	n := newNet(t)
	ev := &events{}
	var asked atomic.Value
	d, _ := n.device(nil, func(c *Config) {
		c.Authorize = func(_ context.Context, r Request) error {
			asked.Store(r)
			if r.AR.ControllerName == "tool" {
				return &pnio.StatusError{Op: "authorize", Status: pnio.ServiceStatus(pnio.CodeConnect, pnio.Code1ARBlock, 4)}
			}
			return errNo
		}
		c.Events = ev.add
	})
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	_, err := p.connect(req)
	wantStatus(t, err, pnio.Code1CMRPC, pnio.CMRPCStateConflict)
	r := asked.Load().(Request)
	if r.Op != OpConnect || r.AR.UUID != req.AR.ARUUID || r.AR.ID != 0 || r.Replaces != nil || r.Source == nil || len(r.Submodules) == 0 {
		t.Fatalf("request %+v", r)
	}
	_, err = p.connect(p.ioSAR())
	wantStatus(t, err, pnio.Code1ARBlock, 4)
	if len(d.ARs()) != 0 {
		t.Fatalf("ARs %+v", d.ARs())
	}
	<-d.obs.Drained() // Events are delivered on the observation goroutine
	got := ev.all()
	if len(got) != 4 {
		t.Fatalf("events %+v", got)
	}
	for i, e := range got {
		want := EventDecided
		if i%2 == 1 {
			want = EventConnectRefused
		}
		if e.Kind != want || e.Op != OpConnect || e.Err == nil || e.Status.OK() || e.Source == nil || e.Time.IsZero() || e.ARID != 0 {
			t.Fatalf("event %d %+v", i, e)
		}
	}
	if got[0].ARUUID != req.AR.ARUUID || got[0].Status.Code2 != pnio.CMRPCStateConflict {
		t.Fatalf("first %+v", got[0])
	}
}

// TestAuthorizeConnectBeforeRerun: a refused rerun leaves the AR it would
// have replaced untouched, and the decision is told which AR that is.
func TestAuthorizeConnectBeforeRerun(t *testing.T) {
	n := newNet(t)
	var refuse atomic.Bool
	var replaces atomic.Value
	d, _ := n.device(nil, func(c *Config) {
		c.Authorize = policy(func(r Request) error {
			if r.Op == OpConnect && refuse.Load() {
				replaces.Store(r.Replaces)
				return errNo
			}
			return nil
		})
	})
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	before := d.ARs()[0]
	refuse.Store(true)
	_, err := p.connect(req)
	wantStatus(t, err, pnio.Code1CMRPC, pnio.CMRPCStateConflict)
	rp, _ := replaces.Load().(*ARInfo)
	if rp == nil || rp.ID != before.ID || rp.UUID != req.AR.ARUUID {
		t.Fatalf("replaces %+v", rp)
	}
	after := d.ARs()
	if len(after) != 1 || after[0].ID != before.ID || after[0].State != ARStateData {
		t.Fatalf("AR after a refused rerun: %+v", after)
	}
}

// TestAuthorizeRecordSweep sends every record index to every kind of
// subslot (the DAP, the interface, a port, an IO submodule) through a
// decision that refuses reads and writes: each is answered "access
// denied", none reaches the handler, and none changes the device's
// records, I&M or port state, the ones it serves itself included.
func TestAuthorizeRecordSweep(t *testing.T) {
	n := newNet(t)
	h := &spyHandler{}
	var asked atomic.Int64
	d, _ := n.device(h, func(c *Config) {
		c.Authorize = policy(func(r Request) error {
			if r.Op == OpRead || r.Op == OpWrite {
				asked.Add(1)
				return errNo
			}
			return nil
		})
	})
	p := n.peer(d, "192.168.0.2", true)
	sar := p.ioSAR()
	// The sweep takes longer than the default idle release of an IOSAR
	// under the race detector: the longest activity timeout, and a touch
	// per pass.
	sar.AR.ActivityTimeoutFactor = 1000
	if _, err := p.connect(sar); err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	a := d.ars[sar.AR.ARUUID]
	records := maps.Clone(d.records)
	im := d.im
	checks, adjusts := len(d.pd.checks), len(d.pd.adjusts)
	d.mu.Unlock()
	ctx := context.WithValue(context.Background(), sourceKey{}, p.rc.Addr())
	want := int64(0)
	for _, s := range [][2]uint16{{0, 1}, {0, 0x8000}, {0, 0x8001}, {2, 1}} {
		a.touch()
		for i := range 0x10000 {
			idx := pnio.Index(i)
			if idx >= 0xC000 && s != [2]uint16{0, 1} {
				continue // not addressed to a subslot: one pass is enough
			}
			want += 2
			if _, err := d.readRecordData(ctx, a, pnio.ReadReq{Slot: s[0], Subslot: s[1], Index: idx, Length: 64}); asStatus(err, false).Code1 != pnio.RWAccessDenied {
				t.Fatalf("read %d/%d 0x%04X: %v", s[0], s[1], i, err)
			}
			if err := d.writeRecordData(ctx, a, pnio.WriteReq{Slot: s[0], Subslot: s[1], Index: idx, Length: 2}, []byte{0, 2}); asStatus(err, true).Code1 != pnio.RWAccessDenied {
				t.Fatalf("write %d/%d 0x%04X: %v", s[0], s[1], i, err)
			}
		}
	}
	if asked.Load() != want {
		t.Fatalf("asked %d, want %d", asked.Load(), want)
	}
	if h.reads.Load() != 0 || h.writes.Load() != 0 {
		t.Fatalf("handler: %d reads, %d writes", h.reads.Load(), h.writes.Load())
	}
	d.mu.Lock()
	same := maps.EqualFunc(records, d.records, slices.Equal) && im == d.im && checks == len(d.pd.checks) && adjusts == len(d.pd.adjusts)
	d.mu.Unlock()
	if !same {
		t.Fatal("a refused write changed the device")
	}
	// The same on the wire, a WriteMultiple included: each item is asked.
	rec := controller.Record{Slot: 2, Subslot: 1, Index: 0x10}
	ctxw, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := p.rc.Read(ctxw, sar.AR.ARUUID, rec, 0)
	wantStatus(t, err, pnio.RWAccessDenied, 0)
	wantStatus(t, p.rc.Write(ctxw, sar.AR.ARUUID, rec, []byte{0, 3}), pnio.RWAccessDenied, 0)
	_, err = p.rc.Read(ctxw, rpc.UUID{}, rec, 0)
	wantStatus(t, err, pnio.RWAccessDenied, 0)
	before := asked.Load()
	// The statuses are per item; the call itself succeeds.
	st, err := p.rc.WriteMultiple(ctxw, sar.AR.ARUUID, []controller.WriteItem{{Record: rec, Data: []byte{0, 3}}, {Record: controller.Record{Slot: 0, Subslot: 1, Index: pnio.IndexIM1}, Data: []byte{0}}})
	if err != nil || len(st) != 2 || st[0].Code1 != pnio.RWAccessDenied || st[1].Code1 != pnio.RWAccessDenied || asked.Load() != before+2 {
		t.Fatalf("write multiple %v %+v asked %d", err, st, asked.Load()-before)
	}
}

// TestAuthorizeRecordAllowed: an allowed write takes effect, the decision
// gets a copy of the data, and the decision and the AR share their key.
func TestAuthorizeRecordAllowed(t *testing.T) {
	n := newNet(t)
	ev := &events{}
	d, _ := n.device(nil, func(c *Config) {
		c.Authorize = policy(func(r Request) error {
			if r.Op == OpWrite {
				r.Data[1] = 9 // a copy: the device stores what was sent
			}
			return nil
		})
		c.Events = func(e Event) {
			ev.add(e)
			panic("an observation that panics changes nothing")
		}
	})
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rec := controller.Record{Slot: 2, Subslot: 1, Index: 0x10}
	if err := p.rc.Write(ctx, req.AR.ARUUID, rec, []byte{0, 4}); err != nil {
		t.Fatal(err)
	}
	if b, err := p.rc.Read(ctx, req.AR.ARUUID, rec, 0); err != nil || !slices.Equal(b, []byte{0, 4}) {
		t.Fatalf("read %v %v", b, err)
	}
	id := d.ARs()[0].ID
	var write *Event
	<-d.obs.Drained()
	for _, e := range ev.all() {
		if e.Kind == EventDecided && e.Op == OpWrite {
			write = &e
		}
	}
	if id == 0 || write == nil || write.ARID != id || write.ARUUID != req.AR.ARUUID || write.Index != 0x10 || write.Slot != 2 || write.Err != nil || !write.Status.OK() {
		t.Fatalf("AR %d, write event %+v", id, write)
	}
}

// TestAuthorizeControl: a refused PrmEnd leaves the AR parameterizing and
// a refused PrmBegin leaves it in Data; a Release is not asked.
func TestAuthorizeControl(t *testing.T) {
	n := newNet(t)
	var refuse atomic.Bool
	var ops sync.Map
	d, _ := n.device(nil, func(c *Config) {
		c.Authorize = policy(func(r Request) error {
			ops.Store(r.Op, true)
			if r.Op != OpConnect && refuse.Load() {
				return errNo
			}
			return nil
		})
	})
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	if _, err := p.connect(req); err != nil {
		t.Fatal(err)
	}
	refuse.Store(true)
	wantStatus(t, p.prmEnd(req), pnio.Code1CMRPC, pnio.CMRPCStateConflict)
	if s, _ := arState(d, req.AR.ARUUID); s != ARStateParameterizing {
		t.Fatalf("state %s", s)
	}
	refuse.Store(false)
	if err := p.prmEnd(req); err != nil {
		t.Fatal(err)
	}
	waitAR(t, d, req.AR.ARUUID, ARStateData)
	refuse.Store(true)
	wantStatus(t, p.control(req, pnio.BlockPrmBeginReq, pnio.CmdPrmBegin), pnio.Code1CMRPC, pnio.CMRPCStateConflict)
	if s, _ := arState(d, req.AR.ARUUID); s != ARStateData {
		t.Fatalf("state %s", s)
	}
	if err := p.release(req); err != nil {
		t.Fatalf("release: %v", err)
	}
	for _, op := range []Operation{OpConnect, OpPrmEnd, OpPrmBegin} {
		if _, ok := ops.Load(op); !ok {
			t.Errorf("%s not asked", op)
		}
	}
	for op, want := range map[Operation]string{OpConnect: "connect", OpRead: "read", OpWrite: "write", OpPrmBegin: "prm-begin", OpPrmEnd: "prm-end", 0: "Operation(0)"} {
		if op.String() != want {
			t.Errorf("%d: %s", op, op)
		}
	}
	for k, want := range map[EventKind]string{EventDecided: "decided", EventConnectRefused: "connect-refused", 0: "EventKind(0)"} {
		if k.String() != want {
			t.Errorf("%d: %s", k, k)
		}
	}
}

// TestAuthorizeFailures: a decision that panics or ends its goroutine
// refuses; the device goes on and serves the next request.
func TestAuthorizeFailures(t *testing.T) {
	for name, f := range map[string]func(){"panic": func() { panic("decision") }, "goexit": runtime.Goexit} {
		t.Run(name, func(t *testing.T) {
			n := newNet(t)
			var fail atomic.Bool
			fail.Store(true)
			h := &spyHandler{}
			d, _ := n.device(h, func(c *Config) {
				c.Authorize = policy(func(r Request) error {
					if fail.Load() && r.Op != OpPrmEnd {
						f()
					}
					return nil
				})
			})
			p := n.peer(d, "192.168.0.2", true)
			req := p.ioCAR()
			_, err := p.connect(req)
			wantStatus(t, err, pnio.Code1CMRPC, pnio.CMRPCStateConflict)
			fail.Store(false)
			p.establish(req)
			fail.Store(true)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			rec := controller.Record{Slot: 2, Subslot: 1, Index: 0x20}
			_, err = p.rc.Read(ctx, req.AR.ARUUID, rec, 0)
			wantStatus(t, err, pnio.RWAccessDenied, 0)
			wantStatus(t, p.rc.Write(ctx, req.AR.ARUUID, rec, []byte{1}), pnio.RWAccessDenied, 0)
			wantStatus(t, p.control(req, pnio.BlockPrmBeginReq, pnio.CmdPrmBegin), pnio.Code1CMRPC, pnio.CMRPCStateConflict)
			if h.reads.Load() != 0 || h.writes.Load() != 0 {
				t.Fatal("a failed decision reached the handler")
			}
			fail.Store(false)
			if _, err := p.rc.Read(ctx, req.AR.ARUUID, rec, 0); err != nil {
				t.Fatalf("read after: %v", err)
			}
		})
	}
}

// TestAuthorizeLateAllow: a read whose decision allows after its AR was
// aborted (AbortAR) does not start, and nothing happens while the decision
// blocks; a Connect whose decision allows after its deadline creates no
// AR.
func TestAuthorizeLateAllow(t *testing.T) {
	n := newNet(t)
	h := &spyHandler{}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	d, _ := n.device(h, func(c *Config) {
		c.Authorize = func(ctx context.Context, r Request) error {
			switch {
			case r.Op == OpRead && r.Record.Index == 0x20:
				once.Do(func() { close(entered) })
				<-release
			case r.Op == OpConnect && r.AR.ControllerName == "tool":
				<-ctx.Done() // the deadline of the Connect
			}
			return nil
		}
	})
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := p.rc.Read(ctx, req.AR.ARUUID, controller.Record{Slot: 2, Subslot: 1, Index: 0x20}, 0)
		done <- err
	}()
	<-entered
	time.Sleep(20 * time.Millisecond)
	if h.reads.Load() != 0 {
		t.Fatal("read while the decision blocks")
	}
	released, err := d.AbortARDone(req.AR.ARUUID)
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	wantStatus(t, <-done, pnio.RWAccessDenied, 0)
	if h.reads.Load() != 0 {
		t.Fatal("a late allow started the read")
	}
	// Until its teardown has released it, the AR is found and a further
	// request joins its abort; afterwards it is gone.
	<-released
	if err := d.AbortAR(req.AR.ARUUID); !errors.Is(err, profinet.ErrNotFound) {
		t.Fatalf("AbortAR of a released AR: %v", err)
	}
	sar := p.ioSAR()
	sar.AR.ActivityTimeoutFactor = 1 // 100 ms
	_, err = p.connect(sar)
	wantStatus(t, err, pnio.Code1CMRPC, pnio.CMRPCStateConflict)
	if len(d.ARs()) != 0 {
		t.Fatalf("ARs %+v", d.ARs())
	}
	// The error of a decision asked after its context ended, for the
	// application's log: it is not asked.
	if a := (&Device{cfg: Config{Authorize: allowAllAuthorizer}, exec: guard.NewExec()}); !errors.Is(a.authorize(canceled(), nil, Request{}), ErrLateDecision) {
		t.Fatal("late decision")
	}
}

func allowAllAuthorizer(context.Context, Request) error { return nil }

func canceled() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// TestStatsAndKeys: Stats reports the cyclic counters of each IOCAR under
// the key of its ARInfo.
func TestStatsAndKeys(t *testing.T) {
	n := newNet(t)
	d, _ := n.device(nil)
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	var id uint64
	for _, a := range d.ARs() {
		id = a.ID
	}
	// A device access AR has no cyclic counters.
	if _, err := p.connect(p.ioSAR()); err != nil {
		t.Fatal(err)
	}
	eventually(t, 2*time.Second, "provider frames", func() bool {
		s := d.Stats()
		return len(s.ARs) == 1 && s.ARs[0].ID == id && s.ARs[0].UUID == req.AR.ARUUID && s.ARs[0].Provider.Sent > 0
	})
	if s := d.Stats(); s.RPC.Requests == 0 {
		t.Fatalf("stats %+v", s)
	}
	if err := d.AbortAR(rpc.NewRandomUUID()); !errors.Is(err, profinet.ErrNotFound) {
		t.Fatal(err)
	}
}

// TestCyclicPathAllocatesNothingUnset pins the per-frame work of the
// device, with no decision point and no observation configured: building
// the input C_SDU and storing the output C_SDU allocate nothing (go1.26
// and go1.27, darwin/arm64 and linux/amd64).
func TestCyclicPathAllocatesNothingUnset(t *testing.T) {
	n := newNet(t)
	d, _ := n.device(nil)
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	d.mu.Lock()
	a := d.ars[req.AR.ARUUID]
	d.mu.Unlock()
	in := make([]byte, a.inLayout.DataLength)
	out := make([]byte, a.outLayout.DataLength)
	if n := testing.AllocsPerRun(1000, func() {
		d.fillInputs(a, in)
		d.storeOutputs(a, out, rt.DefaultDataStatus)
	}); n != 0 {
		t.Fatalf("%v allocations per cycle", n)
	}
}

// failing returns a function that fails in the given way.
func failing(kind string) func() {
	if kind == "panic" {
		return func() { panic("handler") }
	}
	return runtime.Goexit
}

// failHandler fails in every method.
type failHandler struct{ fail func() }

func (h failHandler) ReadRecord(context.Context, RecordRequest) ([]byte, error) {
	h.fail()
	return nil, nil
}

func (h failHandler) WriteRecord(context.Context, RecordRequest, []byte) error {
	h.fail()
	return nil
}

func (h failHandler) PrmEnd(context.Context, ARInfo) error {
	h.fail()
	return nil
}

func (h failHandler) StateChanged(ARInfo, ARState, ARState) { h.fail() }
func (h failHandler) AlarmAck(ARInfo, pnio.AlarmAck)        { h.fail() }
func (h failHandler) Signal()                               { h.fail() }
func (h failHandler) NameChanged(string, bool)              { h.fail() }
func (h failHandler) IPChanged(dcp.IPSuite, bool)           { h.fail() }

func (h failHandler) ResetToFactory(uint16) dcp.BlockError {
	h.fail()
	return dcp.BlockErrorNone
}

// TestGuardedHandler: each Handler method that panics or ends its
// goroutine returns to the device, and the deciding methods refuse.
func TestGuardedHandler(t *testing.T) {
	for _, kind := range []string{"panic", "goexit"} {
		g := guardedHandler{failHandler{failing(kind)}, profinet.NopLogger(), guard.NewExec()}
		ctx := context.Background()
		if _, err := g.ReadRecord(ctx, RecordRequest{}); asStatus(err, false).Code1 != pnio.RWReadError {
			t.Errorf("%s ReadRecord: %v", kind, err)
		}
		if err := g.WriteRecord(ctx, RecordRequest{}, nil); asStatus(err, true).Code1 != pnio.RWWriteError {
			t.Errorf("%s WriteRecord: %v", kind, err)
		}
		if err := g.PrmEnd(ctx, ARInfo{}); err == nil {
			t.Errorf("%s PrmEnd allowed", kind)
		}
		if code := g.ResetToFactory(dcp.ResetAllData); code != dcp.BlockErrorSetNotPossible {
			t.Errorf("%s ResetToFactory: %s", kind, code)
		}
		g.AlarmAck(ARInfo{}, pnio.AlarmAck{})
		g.Signal()
		g.NameChanged("x", true)
		g.IPChanged(dcp.IPSuite{}, true)
		if err := guardApplyIP(g.x, func(dcp.IPSuite, bool) error { failing(kind)(); return nil })(dcp.IPSuite{}, true); err == nil {
			t.Errorf("%s ApplyIP allowed", kind)
		}
		if code := guardSetDHCP(g.x, func(dcp.DHCPParameter, bool) dcp.BlockError { failing(kind)(); return 0 })(dcp.DHCPParameter{}, true); code != dcp.BlockErrorSetNotPossible {
			t.Errorf("%s SetDHCP: %s", kind, code)
		}
	}
	if guardApplyIP(nil, nil) != nil || guardSetDHCP(nil, nil) != nil {
		t.Fatal("nil callbacks wrapped")
	}
}

// goexitHandler ends its goroutine in StateChanged (on the transition to
// Parameterizing, which a Connect makes on its RPC worker) and in
// WriteRecord, once each.
type goexitHandler struct {
	NopHandler
	state, write atomic.Bool
}

func (h *goexitHandler) StateChanged(_ ARInfo, _, to ARState) {
	if to == ARStateParameterizing && h.state.CompareAndSwap(true, false) {
		runtime.Goexit()
	}
}

func (h *goexitHandler) WriteRecord(ctx context.Context, r RecordRequest, data []byte) error {
	if h.write.CompareAndSwap(true, false) {
		runtime.Goexit()
	}
	return h.NopHandler.WriteRecord(ctx, r, data)
}

// TestHandlerGoexitKeepsDevice: a StateChanged that ends its goroutine
// during a Connect no longer leaves an AR behind that nothing ends, and a
// WriteRecord that ends its goroutine no longer keeps the controller's
// RPC activity busy: the write is refused, the next one served.
func TestHandlerGoexitKeepsDevice(t *testing.T) {
	n := newNet(t)
	h := &goexitHandler{}
	h.state.Store(true)
	h.write.Store(true)
	d, _ := n.device(h)
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rec := controller.Record{Slot: 2, Subslot: 1, Index: 0x10}
	wantStatus(t, p.rc.Write(ctx, req.AR.ARUUID, rec, []byte{0, 5}), pnio.RWWriteError, 0)
	if err := p.rc.Write(ctx, req.AR.ARUUID, rec, []byte{0, 6}); err != nil {
		t.Fatalf("next write: %v", err)
	}
	// The StateChanged that ended its goroutine is counted as failed on
	// the observation goroutine, which went on.
	for deadline := time.Now().Add(failSafe); d.Stats().Callbacks.Observations.Failed != 1; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("observations %+v", d.Stats().Callbacks.Observations)
		}
	}
}

// TestAuthorizeRecordStatus: a *pnio.StatusError of the decision selects
// the PNIORW status of a refused read.
func TestAuthorizeRecordStatus(t *testing.T) {
	n := newNet(t)
	d, _ := n.device(nil, func(c *Config) {
		c.Authorize = policy(func(r Request) error {
			if r.Op == OpRead {
				return RecordError(pnio.RWInvalidIndex, 7)
			}
			return nil
		})
	})
	p := n.peer(d, "192.168.0.2", true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := p.rc.Read(ctx, rpc.UUID{}, controller.Record{Slot: 2, Subslot: 1, Index: 0x10}, 0)
	wantStatus(t, err, pnio.RWInvalidIndex, 7)
}

// TestAuthorizeConnectReplacedMeanwhile: when another Connect of the same
// AR UUID establishes the AR while a decision runs, the decided Connect
// would replace an AR its decision was not asked about: it is refused, and
// the other AR stays.
func TestAuthorizeConnectReplacedMeanwhile(t *testing.T) {
	n := newNet(t)
	entered, proceed := make(chan struct{}), make(chan struct{})
	d, _ := n.device(nil, func(c *Config) {
		c.Authorize = policy(func(r Request) error {
			if r.Op == OpConnect && r.AR.SessionKey == 7 {
				close(entered)
				<-proceed
			}
			return nil
		})
	})
	p1 := n.peer(d, "192.168.0.2", true)
	p2 := n.peer(d, "192.168.0.3", true)
	first := p1.ioSAR()
	first.AR.SessionKey = 7
	done := make(chan error, 1)
	go func() {
		_, err := p1.connect(first)
		done <- err
	}()
	<-entered
	second := p2.ioSAR()
	second.AR.ARUUID = first.AR.ARUUID
	if _, err := p2.connect(second); err != nil {
		t.Fatal(err)
	}
	close(proceed)
	wantStatus(t, <-done, pnio.Code1CMRPC, pnio.CMRPCStateConflict)
	if ars := d.ARs(); len(ars) != 1 || ars[0].SessionKey != second.AR.SessionKey {
		t.Fatalf("ARs %+v", ars)
	}
}

// panicMetrics panics in every method.
type panicMetrics struct{ profinet.NopMetrics }

func (panicMetrics) OnStateChange(string, string, string, error) { panic("metrics") }
func (panicMetrics) OnConnect(string, time.Duration, error)      { panic("metrics") }

// TestMetricsFailureChangesNothing: a Metrics that panics on the
// transitions and the Connect leaves the AR to reach Data.
func TestMetricsFailureChangesNothing(t *testing.T) {
	n := newNet(t)
	d, _ := n.device(nil, func(c *Config) { c.Metrics = panicMetrics{} })
	p := n.peer(d, "192.168.0.2", true)
	p.establish(p.ioCAR())
}
