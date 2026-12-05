// SPDX-License-Identifier: MIT

package device

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/alarm"
	"github.com/otfabric/go-profinet/controller"
	"github.com/otfabric/go-profinet/dcp"
	"github.com/otfabric/go-profinet/pnio"
)

// holdOnce blocks every caller until the test releases it; entered is
// closed by the first.
type holdOnce struct {
	entered chan struct{}
	gate    chan struct{}
	once    sync.Once
}

func newHoldOnce() *holdOnce {
	return &holdOnce{entered: make(chan struct{}), gate: make(chan struct{})}
}

func (g *holdOnce) hold() {
	g.once.Do(func() { close(g.entered) })
	<-g.gate
}

type signalHolder struct {
	NopHandler
	g *holdOnce
}

func (h *signalHolder) Signal() { h.g.hold() }

func newDCPClient(t *testing.T, p *peer) *dcp.Client {
	t.Helper()
	cli, err := dcp.NewClient(p.mux, dcp.ClientOptions{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// TestSetCallbackDoesNotStallIdentify: while the application code of a
// DCP Set (Signal, the policy's Audit or Authorize) blocks, another
// tool's Identify is answered.
func TestSetCallbackDoesNotStallIdentify(t *testing.T) {
	for _, site := range []string{"Signal", "Audit", "Authorize"} {
		t.Run(site, func(t *testing.T) {
			g := newHoldOnce()
			defer close(g.gate)
			n := newNet(t)
			d, _ := n.device(&signalHolder{g: g}, func(c *Config) {
				c.CloseTimeout = 50 * time.Millisecond
				switch site {
				case "Audit":
					c.DCPPolicy.Audit = func(dcp.AuditEvent) { g.hold() }
				case "Authorize":
					c.DCPPolicy.Authorize = func(context.Context, dcp.SetRequest) error { g.hold(); return nil }
				}
			})
			a := n.peer(d, "192.168.0.2", false)
			b := n.peer(d, "192.168.0.3", false)
			ca, cb := newDCPClient(t, a), newDCPClient(t, b)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			go func() { _ = ca.Signal(ctx, d.mux.HardwareAddr()) }()
			within(t, g.entered, "the callback")
			ictx, icancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer icancel()
			if _, err := cb.IdentifyName(ictx, "dut", 0); err != nil {
				t.Fatalf("Identify while a %s callback blocks: %v", site, err)
			}
		})
	}
}

// TestSaveDoesNotStallIdentify: while the Store saves a permanent name,
// another tool's Identify is answered.
func TestSaveDoesNotStallIdentify(t *testing.T) {
	g := newHoldOnce()
	defer close(g.gate)
	st := &blockStore{entered: g.entered, gate: g.gate}
	n := newNet(t)
	d, _ := n.device(nil, func(c *Config) { c.Store = st; c.CloseTimeout = 50 * time.Millisecond })
	a := n.peer(d, "192.168.0.2", false)
	b := n.peer(d, "192.168.0.3", false)
	ca, cb := newDCPClient(t, a), newDCPClient(t, b)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { _ = ca.SetName(ctx, d.mux.HardwareAddr(), "other", true) }()
	within(t, g.entered, "Save")
	ictx, icancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer icancel()
	if _, err := cb.IdentifyName(ictx, "dut", 0); err != nil {
		t.Fatalf("Identify while a Save blocks: %v", err)
	}
}

type recordMetricsHolder struct {
	profinet.NopMetrics
	g *holdOnce
}

func (m *recordMetricsHolder) OnRecord(string, string, uint16, time.Duration, error) { m.g.hold() }

// TestRecordMetricsDoNotWithholdTheResponse: a Metrics.OnRecord that
// blocks does not withhold the record response.
func TestRecordMetricsDoNotWithholdTheResponse(t *testing.T) {
	g := newHoldOnce()
	defer close(g.gate)
	n := newNet(t)
	d, _ := n.device(nil, func(c *Config) { c.Metrics = &recordMetricsHolder{g: g}; c.CloseTimeout = 50 * time.Millisecond })
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for i := 0; i < 2; i++ {
		if _, err := p.rc.Read(ctx, req.AR.ARUUID, controller.Record{Slot: 0, Subslot: 1, Index: pnio.IndexIM0}, 0); err != nil {
			t.Fatalf("read %d while Metrics.OnRecord blocks: %v", i, err)
		}
	}
}

type alarmMetricsHolder struct {
	profinet.NopMetrics
	g *holdOnce
}

func (m *alarmMetricsHolder) OnAlarm(string, string, bool) { m.g.hold() }

// TestAlarmMetricsDoNotWithholdTheAlarm: a Metrics.OnAlarm that blocks
// does not withhold the alarm from the controller.
func TestAlarmMetricsDoNotWithholdTheAlarm(t *testing.T) {
	g := newHoldOnce()
	defer close(g.gate)
	n := newNet(t)
	d, _ := n.device(nil, func(c *Config) { c.Metrics = &alarmMetricsHolder{g: g}; c.CloseTimeout = 50 * time.Millisecond })
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	resp, err := p.connect(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = p.prmEnd(req)
	waitAR(t, d, req.AR.ARUUID, ARStateData)
	got := make(chan struct{}, 4)
	p.openAlarms(req, resp, func(_ bool, an pnio.AlarmNotification, ep *alarm.Endpoint) {
		got <- struct{}{}
		ack := pnio.AckFor(&an, pnio.Status{})
		go func() { _ = ep.Send(context.Background(), ack.Append(nil)) }()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go func() { _ = d.SendAlarm(ctx, Alarm{Type: pnio.AlarmProcess, Slot: 1, Subslot: 1}) }()
	within(t, g.entered, "OnAlarm")
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("the alarm was not sent while Metrics.OnAlarm blocks")
	}
}

type writeHolder struct {
	NopHandler
	g *holdOnce
}

func (h *writeHolder) WriteRecord(context.Context, RecordRequest, []byte) error {
	h.g.hold()
	return nil
}

// TestLateModeledWriteNotStored: a modeled write whose Handler returns
// after its AR ended is answered with "state conflict" and stored
// nowhere: neither the AR of another controller that owns the submodule
// now nor a later AR reads it.
func TestLateModeledWriteNotStored(t *testing.T) {
	g := newHoldOnce()
	n := newNet(t)
	d, _ := n.device(&writeHolder{g: g}, func(c *Config) { c.CloseTimeout = 50 * time.Millisecond })
	a := n.peer(d, "192.168.0.2", true)
	b := n.peer(d, "192.168.0.3", true)
	reqA := a.ioCAR()
	a.establish(reqA)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rec := controller.Record{Slot: 2, Subslot: 1, Index: 0x0010}
	written := []byte{0xAB, 0xCD}
	doneA := make(chan error, 1)
	go func() { doneA <- a.rc.Write(ctx, reqA.AR.ARUUID, rec, written) }()
	within(t, g.entered, "WriteRecord")
	if err := d.AbortAR(reqA.AR.ARUUID); err != nil {
		t.Fatal(err)
	}
	if ch, err := d.AbortARDone(reqA.AR.ARUUID); err == nil {
		within(t, ch, "the release")
	}
	reqB := b.ioCAR()
	b.establish(reqB)
	close(g.gate)
	// The answer is sent after the write was stored or refused.
	wantStatus(t, <-doneA, pnio.RWStateConflict, 0)
	d.mu.Lock()
	v, ok := d.records[recKey{2, 1, 0x0010}]
	d.mu.Unlock()
	if ok && string(v) == string(written) {
		t.Fatalf("the late write was stored: %x", v)
	}
	if got, err := b.rc.Read(ctx, reqB.AR.ARUUID, rec, 0); err == nil && string(got) == string(written) {
		t.Fatalf("another controller's AR reads the late write: %x", got)
	}
	_ = b.release(reqB)
	waitAR(t, d, reqB.AR.ARUUID, ARStateClosed)
	reqC := b.ioCAR()
	b.establish(reqC)
	if got, err := b.rc.Read(ctx, reqC.AR.ARUUID, rec, 0); err == nil && string(got) == string(written) {
		t.Fatalf("a later AR reads the late write: %x", got)
	}
}
