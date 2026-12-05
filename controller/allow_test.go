// SPDX-License-Identifier: MIT

package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/dcp"
	"github.com/otfabric/go-profinet/device"
	"github.com/otfabric/go-profinet/internal/leakcheck"
	"github.com/otfabric/go-profinet/model"
	"github.com/otfabric/go-profinet/pnio"
	"github.com/otfabric/go-profinet/rpc"
)

// refusalLog records the Refusals of an allow-list.
type refusalLog struct {
	mu  sync.Mutex
	all []Refusal
}

func (r *refusalLog) add(f Refusal) {
	r.mu.Lock()
	r.all = append(r.all, f)
	r.mu.Unlock()
}

func (r *refusalLog) list() []Refusal {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Refusal(nil), r.all...)
}

func (r *refusalLog) last(t *testing.T) Refusal {
	t.Helper()
	l := r.list()
	if len(l) == 0 {
		t.Fatal("no refusal reported")
	}
	return l[len(l)-1]
}

// textLog is a Logger that keeps formatted lines.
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

func wantNotAllowed(t *testing.T, err error, op Operation, rec Record) {
	t.Helper()
	var na *NotAllowedError
	if !errors.As(err, &na) || na.Op != op || na.Record != rec || !errors.Is(err, profinet.ErrNotAllowed) || errors.Is(err, profinet.ErrRejected) {
		t.Fatalf("err %v, want %s %s not allowed", err, op, rec)
	}
}

func TestOperationAndErrorStrings(t *testing.T) {
	want := map[Operation]string{OpConnect: "connect", OpRead: "read", OpReadImplicit: "read-implicit", OpWrite: "write",
		OpPrmBegin: "prm-begin", OpPrmEnd: "prm-end", OpOtherControl: "other-control", OpDCPSet: "dcp-set", 0: "Operation(0)", 99: "Operation(99)"}
	for o, s := range want {
		if o.String() != s {
			t.Errorf("%d: %q, want %q", uint8(o), o.String(), s)
		}
	}
	rec := Record{Slot: 2, Subslot: 1, Index: 0x10}
	if got := (&NotAllowedError{Op: OpWrite, Record: rec}).Error(); got != "controller: write "+rec.String()+": profinet: not allowed by the local allow-list" {
		t.Errorf("%q", got)
	}
	if got := (&NotAllowedError{Op: OpConnect}).Error(); got != "controller: connect: profinet: not allowed by the local allow-list" {
		t.Errorf("%q", got)
	}
}

// TestAllowlistConfig: an allow-list with an unknown operation or a
// reversed index range is refused, and so is a controller with both
// allow-lists.
func TestAllowlistConfig(t *testing.T) {
	n := newNet(t)
	nd := n.node(ctrlIP)
	bad := []*Allowlist{
		{Operations: []Operation{OpRead, 0}},
		{Operations: []Operation{OpDCPSet + 1}},
		{Operations: []Operation{OpRead}, ReadIndexes: []IndexRange{{First: 0x20, Last: 0x10}}},
		{Operations: []Operation{OpWrite}, WriteIndexes: []IndexRange{{First: 0x8000, Last: 0x7FFF}}},
	}
	for i, a := range bad {
		if _, err := New(Config{Mux: nd.mux, ListenPacket: nd.stack.ListenPacket, Allowed: a}); !errors.Is(err, profinet.ErrInvalidConfig) {
			t.Errorf("%d: New: %v", i, err)
		}
		if _, err := NewRecordClientWith(nil, nil, rpc.NilUUID, RecordClientOptions{Allowed: a}); !errors.Is(err, profinet.ErrInvalidConfig) {
			t.Errorf("%d: NewRecordClientWith: %v", i, err)
		}
	}
	_, err := New(Config{Mux: nd.mux, ListenPacket: nd.stack.ListenPacket, Allowed: &Allowlist{}, DCP: dcp.ClientOptions{Allowed: &dcp.SetAllowlist{}}})
	if !errors.Is(err, profinet.ErrInvalidConfig) {
		t.Fatalf("both allow-lists: %v", err)
	}
	// With a Logger: its lane stops too.
	before := leakcheck.Snapshot()
	lg := profinet.NewStdLogger(nil)
	if _, err := New(Config{Mux: nd.mux, ListenPacket: nd.stack.ListenPacket, Allowed: bad[0], Logger: lg}); !errors.Is(err, profinet.ErrInvalidConfig) {
		t.Fatalf("New: %v", err)
	}
	_, err = New(Config{Mux: nd.mux, ListenPacket: nd.stack.ListenPacket, Allowed: &Allowlist{}, DCP: dcp.ClientOptions{Allowed: &dcp.SetAllowlist{}}, Logger: lg})
	if !errors.Is(err, profinet.ErrInvalidConfig) {
		t.Fatalf("both allow-lists: %v", err)
	}
	if left := leakcheck.Wait(before, 5*time.Second); len(left) != 0 {
		t.Fatalf("leaked:\n%s", leakcheck.Report(left))
	}
}

// TestAllowlistDCPDerivation: what Config.Allowed lets the controller's
// DCP requester send.
func TestAllowlistDCPDerivation(t *testing.T) {
	for _, c := range []struct {
		name    string
		a       Allowlist
		allowed []dcp.BlockID
		refused []dcp.BlockID
	}{
		{"no OpDCPSet", Allowlist{Operations: []Operation{OpRead}, DCPBlocks: []dcp.BlockID{dcp.DeviceName}}, nil, []dcp.BlockID{dcp.DeviceName, dcp.IPParameter, dcp.CtrlSignal}},
		{"OpDCPSet, every block", Allowlist{Operations: []Operation{OpDCPSet}}, []dcp.BlockID{dcp.DeviceName, dcp.IPParameter, dcp.CtrlReset}, nil},
		{"OpDCPSet, some blocks", Allowlist{Operations: []Operation{OpDCPSet}, DCPBlocks: []dcp.BlockID{dcp.CtrlSignal}}, []dcp.BlockID{dcp.CtrlSignal}, []dcp.BlockID{dcp.DeviceName, dcp.IPParameter}},
	} {
		t.Run(c.name, func(t *testing.T) {
			n := newNet(t)
			ctl, _ := n.controller(func(cfg *Config) { cfg.Allowed = &c.a })
			for _, b := range c.allowed {
				if !ctl.DCP().Allows(b) {
					t.Errorf("%s refused", b)
				}
			}
			for _, b := range c.refused {
				if ctl.DCP().Allows(b) {
					t.Errorf("%s allowed", b)
				}
			}
		})
	}
}

// TestAllowlistStartup: AddDevice refuses a device whose startup the
// allow-lists refuse, before anything is sent and without a Refusal.
func TestAllowlistStartup(t *testing.T) {
	param := Parameter{Slot: 2, Subslot: 1, Index: 0x10, Data: []byte{0, 1}}
	all := []Operation{OpConnect, OpRead, OpReadImplicit, OpWrite, OpPrmBegin, OpPrmEnd, OpOtherControl, OpDCPSet}
	without := func(o Operation) []Operation {
		var out []Operation
		for _, x := range all {
			if x != o {
				out = append(out, x)
			}
		}
		return out
	}
	for _, c := range []struct {
		name  string
		a     *Allowlist
		dcp   *dcp.SetAllowlist
		cfg   DeviceConfig
		check func(error) bool
	}{
		{"no connect", &Allowlist{Operations: without(OpConnect)}, nil, DeviceConfig{}, func(err error) bool {
			var na *NotAllowedError
			return errors.As(err, &na) && na.Op == OpConnect
		}},
		{"no PrmEnd", &Allowlist{Operations: without(OpPrmEnd)}, nil, DeviceConfig{}, func(err error) bool {
			var na *NotAllowedError
			return errors.As(err, &na) && na.Op == OpPrmEnd
		}},
		{"no write", &Allowlist{Operations: without(OpWrite)}, nil, DeviceConfig{Parameters: []Parameter{param}}, func(err error) bool {
			var na *NotAllowedError
			return errors.As(err, &na) && na.Op == OpWrite && na.Record == Record{Slot: 2, Subslot: 1, Index: 0x10}
		}},
		{"parameter outside the write indexes", &Allowlist{Operations: all, WriteIndexes: []IndexRange{{0x11, 0x7FFF}}}, nil, DeviceConfig{Parameters: []Parameter{param}}, func(err error) bool {
			var na *NotAllowedError
			return errors.As(err, &na) && na.Op == OpWrite && na.Record.Index == 0x10
		}},
		{"IP assignment, Config.Allowed", &Allowlist{Operations: all, DCPBlocks: []dcp.BlockID{dcp.DeviceName}}, nil, DeviceConfig{IP: suite(devIP), AssignIP: true}, func(err error) bool {
			var na *dcp.NotAllowedError
			return errors.As(err, &na) && na.Block == dcp.IPParameter
		}},
		{"IP assignment, Config.DCP.Allowed", nil, &dcp.SetAllowlist{}, DeviceConfig{IP: suite(devIP), AssignIP: true}, func(err error) bool {
			var na *dcp.NotAllowedError
			return errors.As(err, &na) && na.Block == dcp.IPParameter
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			n := newNet(t)
			var rec refusalLog
			if c.a != nil {
				c.a.Refused = rec.add
			}
			ctl, _ := n.controller(func(cfg *Config) { cfg.Allowed, cfg.DCP.Allowed = c.a, c.dcp })
			cfg := c.cfg
			cfg.StationName, cfg.Model = "dut", testModel()
			d, err := ctl.AddDevice(cfg)
			if d != nil || !errors.Is(err, profinet.ErrInvalidConfig) || !errors.Is(err, profinet.ErrNotAllowed) || !c.check(err) {
				t.Fatalf("AddDevice: %v", err)
			}
			if !strings.Contains(err.Error(), `"dut"`) {
				t.Errorf("error %q does not name the device", err)
			}
			if len(rec.list()) != 0 || len(ctl.Devices()) != 0 {
				t.Fatalf("refusals %+v, devices %d", rec.list(), len(ctl.Devices()))
			}
		})
	}
	// Without AssignIP the IP Set is not needed; the device starts.
	n := newNet(t)
	ctl, _ := n.controller(func(cfg *Config) { cfg.Allowed = &Allowlist{Operations: []Operation{OpConnect, OpPrmEnd}} })
	n.device(devIP)
	d, err := ctl.AddDevice(DeviceConfig{StationName: "dut", Model: testModel(), IP: suite(devIP), DataHoldFactor: 100})
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, d, StateRunning, 10*time.Second)
}

// countingAuthorizer allows everything and counts what the device was asked.
type countingAuthorizer struct {
	mu  sync.Mutex
	ops map[device.Operation]int
}

func (c *countingAuthorizer) decide(_ context.Context, r device.Request) error {
	c.mu.Lock()
	if c.ops == nil {
		c.ops = map[device.Operation]int{}
	}
	c.ops[r.Op]++
	c.mu.Unlock()
	return nil
}

func (c *countingAuthorizer) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, v := range c.ops {
		n += v
	}
	return n
}

// TestAllowlistRunning: a controller whose allow-list lets it run a device
// and read and write a few records refuses everything else before it is
// sent, with a typed error and a Refusal, and without a Metrics report.
func TestAllowlistRunning(t *testing.T) {
	n := newNet(t)
	var rec refusalLog
	var met recorder
	log := &textLog{}
	allowed := &Allowlist{
		Operations:   []Operation{OpConnect, OpRead, OpWrite, OpPrmEnd},
		ReadIndexes:  []IndexRange{{0x10, 0x10}, {pnio.IndexIM0, pnio.IndexIM0}},
		WriteIndexes: []IndexRange{{0x10, 0x10}},
		Refused:      rec.add,
	}
	c, _ := n.controller(func(cfg *Config) { cfg.Allowed, cfg.Metrics, cfg.Logger = allowed, &met, log })
	// New keeps a copy.
	allowed.Operations = nil
	var auth countingAuthorizer
	dev, dn := n.device(devIP, func(cfg *device.Config) { cfg.Authorize = auth.decide })
	cd, err := c.AddDevice(DeviceConfig{StationName: "dut", Model: testModel(), DataHoldFactor: 100,
		Parameters: []Parameter{{Slot: 2, Subslot: 1, Index: 0x10, Data: []byte{0, 2}}}})
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, cd, StateRunning, 10*time.Second)
	ctx := context.Background()
	if b, err := cd.ReadRecord(ctx, Record{Slot: 2, Subslot: 1, Index: 0x10}, 0); err != nil || len(b) != 2 {
		t.Fatalf("read %x %v", b, err)
	}
	if err := cd.WriteRecord(ctx, Record{Slot: 2, Subslot: 1, Index: 0x10}, []byte{0, 3}); err != nil {
		t.Fatal(err)
	}
	if _, err := cd.ReadIM0(ctx); err != nil {
		t.Fatal(err)
	}
	if len(rec.list()) != 0 {
		t.Fatalf("refusals %+v", rec.list())
	}
	requests, asked := dev.Stats().RPC.Requests, auth.count()
	<-c.obs.Drained() // the Metrics of the requests above
	met.mu.Lock()
	records := len(met.events)
	met.mu.Unlock()
	ar := cd.ARUUID()
	addr := &net.UDPAddr{IP: net.ParseIP(devIP).To4(), Port: rpc.Port}
	other := Record{Slot: 2, Subslot: 1, Index: 0x11}

	// A write outside the write indexes.
	wantNotAllowed(t, cd.WriteRecord(ctx, other, []byte{1}), OpWrite, other)
	r := rec.last(t)
	if r.Op != OpWrite || r.Station != "dut" || r.Addr.String() != addr.String() || r.AR != ar || r.Record != other || r.Time.IsZero() || !errors.Is(r.Err, profinet.ErrNotAllowed) {
		t.Fatalf("refusal %+v", r)
	}
	// One item of a WriteMultiple refuses the call.
	_, err = cd.WriteMultiple(ctx, []WriteItem{{Record: Record{Slot: 2, Subslot: 1, Index: 0x10}, Data: []byte{0, 4}}, {Record: other, Data: []byte{1}}})
	wantNotAllowed(t, err, OpWrite, other)
	// A read outside the read indexes.
	wantNotAllowed(t, func() error { _, err := cd.ReadDiagnosis(ctx); return err }(), OpRead, Record{Index: pnio.IndexDiagDMQSDevice})
	// A re-parameterization: PrmBegin is not allowed, so nothing is sent.
	err = cd.Reparameterize(ctx, []Parameter{{Slot: 2, Subslot: 1, Index: 0x10, Data: []byte{0, 5}}})
	wantNotAllowed(t, err, OpPrmBegin, Record{})
	if r := rec.last(t); r.Op != OpPrmBegin || r.Station != "dut" || r.AR != ar || r.Addr == nil {
		t.Fatalf("refusal %+v", r)
	}
	// A Control of another kind.
	err = recordsOf(t, cd).Control(ctx, pnio.ControlBlock{Type: pnio.BlockAppReadyReq, ARUUID: ar, Command: pnio.CmdApplicationReady})
	wantNotAllowed(t, err, OpOtherControl, Record{})
	// An implicit read (CheckTopology): the device is unreachable for it.
	rep, err := c.CheckTopology(ctx, []Link{{A: PortRef{Station: "dut", Port: "port-001"}, B: PortRef{Station: "other", Port: "port-001"}}})
	if err != nil || !strings.Contains(rep.Unreachable["dut"], "not allowed") {
		t.Fatalf("topology %+v %v", rep, err)
	}
	if r := rec.last(t); r.Op != OpReadImplicit || r.Station != "dut" || !r.AR.IsNil() || r.Record.Index != pnio.IndexPDRealData {
		t.Fatalf("refusal %+v", r)
	}
	// A DCP Set.
	err = c.DCP().Signal(ctx, dn.mux.HardwareAddr())
	var dna *dcp.NotAllowedError
	if !errors.As(err, &dna) || dna.Block != dcp.CtrlSignal {
		t.Fatalf("signal: %v", err)
	}
	if r := rec.last(t); r.Op != OpDCPSet || r.MAC != dn.mux.HardwareAddr() || r.Block != dcp.CtrlSignal || r.Addr != nil || !errors.Is(r.Err, profinet.ErrNotAllowed) {
		t.Fatalf("refusal %+v", r)
	}
	if got := len(rec.list()); got != 7 {
		t.Fatalf("%d refusals, want 7", got)
	}
	// Nothing reached the device, and no record access was reported.
	if got, a := dev.Stats().RPC.Requests, auth.count(); got != requests || a != asked {
		t.Fatalf("the device received %d requests and was asked %d times after the refusals", got-requests, a-asked)
	}
	<-c.obs.Drained()
	met.mu.Lock()
	n2 := len(met.events)
	met.mu.Unlock()
	if n2 != records {
		t.Fatalf("Metrics reported %d events for refused requests", n2-records)
	}
	if st, _ := cd.State(); st != StateRunning {
		t.Fatalf("state %s", st)
	}
	if !log.has("WARN controller: not allowed op=write station=dut addr=" + addr.String() + " record=" + other.String()) {
		t.Fatalf("log %q", log.lines)
	}
	// A Release is never refused: Close releases the AR.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	eventually(t, 5*time.Second, "the device's AR released", func() bool { return len(dev.ARs()) == 0 })
}

// TestRecordClientWith: a RecordClient of the application's with an
// allow-list; a Release is never refused; a Refused callback that fails
// changes nothing.
func TestRecordClientWith(t *testing.T) {
	n := newNet(t)
	dev, _ := n.device(devIP)
	tool := n.node(ctrlIP)
	pc, err := tool.stack.ListenUDP(0)
	if err != nil {
		t.Fatal(err)
	}
	cli := rpc.NewClient(pc, true, rpc.ClientOptions{})
	t.Cleanup(func() { _ = cli.Close() })
	m := testModel()
	object := pnio.ObjectUUID(1, m.Identity.DeviceID, m.Identity.VendorID)
	var rec refusalLog
	calls := 0
	failing := func(r Refusal) {
		calls++
		rec.add(r)
		switch calls {
		case 1:
			panic("refused panics")
		case 2:
			runtime.Goexit()
		}
	}
	log := &textLog{}
	rc, err := NewRecordClientWith(cli, devAddr(), object, RecordClientOptions{Logger: log, Allowed: &Allowlist{
		Operations: []Operation{OpConnect, OpRead}, Refused: failing,
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s, err := rc.OpenSupervisor(ctx, SupervisorConfig{InitiatorMAC: tool.mux.HardwareAddr(), InitiatorObject: pnio.ObjectUUID(1, 2, 0xF000)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(ctx, Record{Slot: 0, Subslot: model.SubslotDAP, Index: pnio.IndexIM0}, 0); err != nil {
		t.Fatal(err)
	}
	requests := dev.Stats().RPC.Requests
	rec1 := Record{Slot: 2, Subslot: 1, Index: 0x10}
	wantNotAllowed(t, s.Write(ctx, rec1, []byte{0, 1}), OpWrite, rec1)
	_, err = s.WriteMultiple(ctx, nil)
	wantNotAllowed(t, err, OpWrite, Record{API: 0xFFFFFFFF, Slot: 0xFFFF, Subslot: 0xFFFF, Index: pnio.IndexWriteMultiple})
	_, err = rc.Read(ctx, rpc.NilUUID, Record{Index: pnio.IndexAPIData}, 0)
	wantNotAllowed(t, err, OpReadImplicit, Record{Index: pnio.IndexAPIData})
	if dev.Stats().RPC.Requests != requests {
		t.Fatal("a refused request reached the device")
	}
	l := rec.list()
	if len(l) != 3 || l[0].Station != "" || l[0].AR != s.UUID() || l[2].Op != OpReadImplicit {
		t.Fatalf("refusals %+v", l)
	}
	if !log.has("controller: Allowlist.Refused failed error=callback panicked: refused panics") || !log.has("callback ended its goroutine") {
		t.Fatalf("log %q", log.lines)
	}
	// Release is not restricted.
	if err := s.Release(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, 5*time.Second, "the AR released", func() bool { return len(dev.ARs()) == 0 })
	// Without options nothing is restricted, as NewRecordClient.
	open, err := NewRecordClientWith(cli, devAddr(), object, RecordClientOptions{})
	if err != nil || open.allow != nil {
		t.Fatalf("%v %v", open, err)
	}
	if _, err := open.ReadAPIData(ctx, rpc.NilUUID); err != nil {
		t.Fatal(err)
	}
	// An allow-list without operations allows nothing it covers.
	none, err := NewRecordClientWith(cli, devAddr(), object, RecordClientOptions{Allowed: &Allowlist{}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = none.WriteMultiple(ctx, rpc.NilUUID, nil)
	wantNotAllowed(t, err, OpWrite, Record{API: 0xFFFFFFFF, Slot: 0xFFFF, Subslot: 0xFFFF, Index: pnio.IndexWriteMultiple})
	_, err = none.Connect(ctx, &pnio.ConnectRequest{})
	wantNotAllowed(t, err, OpConnect, Record{})
	err = none.Control(ctx, pnio.ControlBlock{Type: pnio.BlockPrmEndPlugReq})
	wantNotAllowed(t, err, OpPrmEnd, Record{})
}

// TestAllowlistDCPSetThroughController: OpDCPSet with DCPBlocks lets the
// controller's requester send those blocks only, and reports the others.
func TestAllowlistDCPSetThroughController(t *testing.T) {
	n := newNet(t)
	var rec refusalLog
	c, _ := n.controller(func(cfg *Config) {
		cfg.Allowed = &Allowlist{Operations: []Operation{OpDCPSet}, DCPBlocks: []dcp.BlockID{dcp.DeviceName}, Refused: rec.add}
	})
	f := n.fake("dut")
	ctx := context.Background()
	mac := f.mux.HardwareAddr()
	if err := c.DCP().SetName(ctx, mac, "renamed", false); err != nil {
		t.Fatal(err)
	}
	if err := c.DCP().SetIP(ctx, mac, suite("192.168.0.20"), false); !errors.Is(err, profinet.ErrNotAllowed) {
		t.Fatalf("err %v", err)
	}
	if r := rec.last(t); r.Op != OpDCPSet || r.Block != dcp.IPParameter || r.MAC != mac {
		t.Fatalf("refusal %+v", r)
	}
	if id := (fakeStation{f}).Identity(); id.NameOfStation != "renamed" || id.IP != suite(devIP) {
		t.Fatalf("identity %+v", id)
	}
}
