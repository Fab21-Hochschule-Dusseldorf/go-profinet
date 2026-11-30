// SPDX-License-Identifier: MIT

package e2e

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	profinet "github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/controller"
	"github.com/otfabric/go-profinet/dcp"
	"github.com/otfabric/go-profinet/device"
	"github.com/otfabric/go-profinet/rpc"
)

type traceKey struct{}

// traceHandler is a slog.Handler that records the message and the trace
// identifier of the context of each entry.
type traceHandler struct {
	mu      *sync.Mutex
	entries *[][2]string
}

func (h traceHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h traceHandler) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h traceHandler) WithGroup(string) slog.Handler            { return h }
func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	id, _ := ctx.Value(traceKey{}).(string)
	h.mu.Lock()
	*h.entries = append(*h.entries, [2]string{r.Message, id})
	h.mu.Unlock()
	return nil
}

func (h traceHandler) trace(msg string) (string, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, e := range *h.entries {
		if e[0] == msg {
			return e[1], true
		}
	}
	return "", false
}

// TestControllerAllowlist: a monitoring controller whose allow-list lets
// it connect and read, against a device on the virtual network. What it may
// not send (a record write, a re-parameterization, a DCP Set) is refused
// before it is sent: the device's decision point is never asked, its
// station keeps its name, and the refusal is a typed error and a Refusal.
// The refusal's log entry carries the application's context
// (ContextLogger).
func TestControllerAllowlist(t *testing.T) {
	e := newEnv(t, 41)
	var mu sync.Mutex
	var asked []device.Operation
	dev, dn := e.device("io-1", "192.168.0.10", testModel(), nil, func(c *device.Config) {
		c.Authorize = func(_ context.Context, r device.Request) error {
			mu.Lock()
			asked = append(asked, r.Op)
			mu.Unlock()
			return nil
		}
	})
	n := e.node("192.168.0.1")
	var refusals []controller.Refusal
	var rmu sync.Mutex
	th := traceHandler{mu: &sync.Mutex{}, entries: &[][2]string{}}
	c, err := controller.New(controller.Config{Mux: n.mux, ListenPacket: n.stack.ListenPacket, StationName: "monitor",
		Logger: profinet.NewSlogLogger(th),
		Allowed: &controller.Allowlist{
			Operations: []controller.Operation{controller.OpConnect, controller.OpPrmEnd, controller.OpRead, controller.OpReadImplicit},
			Refused: func(r controller.Refusal) {
				rmu.Lock()
				refusals = append(refusals, r)
				rmu.Unlock()
			},
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	cd, err := c.AddDevice(controller.DeviceConfig{StationName: "io-1", Model: testModel(), DataHoldFactor: 100})
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, cd, controller.StateRunning, 15*time.Second)
	ctx := context.WithValue(context.Background(), traceKey{}, "trace-7")
	rec := controller.Record{Slot: 2, Subslot: 1, Index: 0x10}
	if b, err := cd.ReadRecord(ctx, rec, 0); err != nil || len(b) != 2 {
		t.Fatalf("read %x %v", b, err)
	}
	mu.Lock()
	before := len(asked)
	mu.Unlock()
	requests := dev.Stats().RPC.Requests

	err = cd.WriteRecord(ctx, rec, []byte{0, 9})
	var na *controller.NotAllowedError
	if !errors.As(err, &na) || na.Op != controller.OpWrite || na.Record != rec || !errors.Is(err, profinet.ErrNotAllowed) {
		t.Fatalf("write: %v", err)
	}
	if err := cd.Reparameterize(ctx, nil); !errors.Is(err, profinet.ErrNotAllowed) {
		t.Fatalf("re-parameterize: %v", err)
	}
	if err := c.DCP().SetName(ctx, dn.mux.HardwareAddr(), "renamed", false); !errors.Is(err, profinet.ErrNotAllowed) {
		t.Fatalf("DCP Set: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	after := len(asked)
	mu.Unlock()
	if after != before || dev.Stats().RPC.Requests != requests {
		t.Fatalf("the device was asked %d times and received %d requests after the refusals", after-before, dev.Stats().RPC.Requests-requests)
	}
	if id, err := c.DCP().GetIdentity(context.Background(), dn.mux.HardwareAddr()); err != nil || id.NameOfStation != "io-1" {
		t.Fatalf("identity %+v %v", id, err)
	}
	rmu.Lock()
	got := append([]controller.Refusal(nil), refusals...)
	rmu.Unlock()
	if len(got) != 3 || got[0].Op != controller.OpWrite || got[0].Station != "io-1" || got[0].AR != cd.ARUUID() ||
		got[1].Op != controller.OpPrmBegin || got[2].Op != controller.OpDCPSet || got[2].Block != dcp.DeviceName {
		t.Fatalf("refusals %+v", got)
	}
	if id, ok := th.trace("controller: not allowed"); !ok || id != "trace-7" {
		t.Fatalf("refusal logged with trace %q (%v)", id, ok)
	}
	if id, ok := th.trace("dcp: set not allowed"); !ok || id != "trace-7" {
		t.Fatalf("DCP refusal logged with trace %q (%v)", id, ok)
	}
	if st, _ := cd.State(); st != controller.StateRunning || len(dev.ARs()) != 1 {
		t.Fatalf("state %s, device ARs %d", st, len(dev.ARs()))
	}
}

// TestRPCServerGuard: a standalone rpc.Server whose handler panics or
// calls runtime.Goexit, on the virtual network. Each failure is answered
// with a FAULT, and the same activity is served next; the server neither
// ends the process nor keeps the activity busy.
func TestRPCServerGuard(t *testing.T) {
	e := newEnv(t, 43)
	srvNode := e.node("192.168.0.30")
	cliNode := e.node("192.168.0.31")
	sc, err := srvNode.stack.ListenPacket(context.Background(), "udp4", ":34964")
	if err != nil {
		t.Fatal(err)
	}
	srv := rpc.NewServer(sc, true, rpc.ServerOptions{Logger: e.log.logger("server"), Workers: 1})
	t.Cleanup(func() { _ = srv.Close() })
	iface := rpc.MustParseUUID("dea00001-6c97-11d1-8271-00a02442df7d")
	srv.Register(iface, 1, rpc.HandlerFunc(func(_ context.Context, r *rpc.Request) ([]byte, error) {
		switch r.Header.OpNum {
		case 1:
			panic("handler panics")
		case 2:
			runtime.Goexit()
		}
		return []byte("ok"), nil
	}))
	pc, err := cliNode.stack.ListenUDP(0)
	if err != nil {
		t.Fatal(err)
	}
	cli := rpc.NewClient(pc, true, rpc.ClientOptions{Retransmit: 200 * time.Millisecond})
	t.Cleanup(func() { _ = cli.Close() })
	act := cli.NewActivity()
	addr := &net.UDPAddr{IP: net.IPv4(192, 168, 0, 30), Port: rpc.Port}
	call := func(op uint16) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := cli.DoActivity(ctx, act, addr, rpc.Call{Iface: iface, IfaceVersion: 1, OpNum: op, Idempotent: true})
		return err
	}
	for _, op := range []uint16{1, 2, 1} {
		var f *rpc.Fault
		if err := call(op); !errors.As(err, &f) || f.Status != rpc.StatusFaultUnspec {
			t.Fatalf("opnum %d: %v", op, err)
		}
		if err := call(0); err != nil {
			t.Fatalf("after opnum %d: %v", op, err)
		}
	}
	if st := srv.Stats(); st.HandlerFailures != 3 || st.Busy != 0 {
		t.Fatalf("stats %+v", st)
	}
}
