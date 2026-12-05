// SPDX-License-Identifier: MIT

package device

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/alarm"
	"github.com/otfabric/go-profinet/controller"
	"github.com/otfabric/go-profinet/internal/leakcheck"
	"github.com/otfabric/go-profinet/pnio"
	"github.com/otfabric/go-profinet/rpc"
)

// failSafe bounds every wait of these tests: a barrier that is not
// reached within it is a hang, and the test fails instead of hanging.
const failSafe = 10 * time.Second

// within fails t unless ch closes within failSafe.
func within(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(failSafe):
		t.Fatalf("%s did not happen", what)
	}
}

// closeDevice calls d.Close on a goroutine of its own and returns a
// channel closed when it returned.
func closeDevice(d *Device) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		_ = d.Close()
		close(done)
	}()
	return done
}

// siteHandler calls do from the Handler method named site, once, and
// reports every AR that reached Closed on closed.
type siteHandler struct {
	*recHandler
	site   string
	do     func(ar ARInfo)
	once   sync.Once
	closed chan rpc.UUID
}

func newSiteHandler(site string) *siteHandler {
	return &siteHandler{recHandler: newRecHandler(), site: site, closed: make(chan rpc.UUID, 8)}
}

func (h *siteHandler) at(site string, ar ARInfo) {
	if site == h.site && h.do != nil {
		h.once.Do(func() { h.do(ar) })
	}
}

func (h *siteHandler) StateChanged(ar ARInfo, from, to ARState) {
	h.recHandler.StateChanged(ar, from, to)
	if to == ARStateData {
		h.at("StateChanged", ar)
	}
	if to == ARStateClosed {
		h.closed <- ar.UUID
	}
}

func (h *siteHandler) AlarmAck(ar ARInfo, ack pnio.AlarmAck) {
	h.recHandler.AlarmAck(ar, ack)
	h.at("AlarmAck", ar)
}

func (h *siteHandler) ReadRecord(ctx context.Context, r RecordRequest) ([]byte, error) {
	h.at("ReadRecord", r.AR)
	return []byte{1}, nil
}

func (h *siteHandler) WriteRecord(ctx context.Context, r RecordRequest, data []byte) error {
	h.at("WriteRecord", r.AR)
	return nil
}

func (h *siteHandler) PrmEnd(ctx context.Context, ar ARInfo) error {
	h.at("PrmEnd", ar)
	return nil
}

// userRecord is a record the device leaves to the handler.
var userRecord = controller.Record{Slot: 1, Subslot: 1, Index: 0x0100}

// acknowledging opens the controller's alarm endpoints of an AR; they
// acknowledge every alarm.
func (p *peer) acknowledging(req *pnio.ConnectRequest, resp *pnio.ConnectResponse) {
	p.openAlarms(req, resp, func(_ bool, an pnio.AlarmNotification, ep *alarm.Endpoint) {
		ack := pnio.AckFor(&an, pnio.Status{})
		go func() { _ = ep.Send(context.Background(), ack.Append(nil)) }()
	})
}

// TestAbortARFromCallbacks (C2, C4 for the abort): AbortAR called from
// each Handler method, from Config.Authorize and from Config.Events
// returns, the AR is released and Close returns. From AlarmAck it used to
// wait for the alarm goroutine it ran on.
func TestAbortARFromCallbacks(t *testing.T) {
	for _, site := range []string{"AlarmAck", "ReadRecord", "WriteRecord", "PrmEnd", "StateChanged", "Authorize", "Events"} {
		t.Run(site, func(t *testing.T) {
			n := newNet(t)
			h := newSiteHandler(site)
			var d *Device
			aborted := make(chan error, 1)
			h.do = func(ar ARInfo) { aborted <- d.AbortAR(ar.UUID) }
			d, _ = n.device(h, func(c *Config) {
				c.Authorize = func(_ context.Context, r Request) error {
					if r.Op == OpRead {
						h.at("Authorize", r.AR)
					}
					return nil
				}
				c.Events = func(e Event) {
					if e.Op == OpRead {
						h.at("Events", ARInfo{UUID: e.ARUUID})
					}
				}
			})
			p := n.peer(d, "192.168.0.2", true)
			req := p.ioCAR()
			ctx, cancel := context.WithTimeout(context.Background(), failSafe)
			defer cancel()
			resp, err := p.connect(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = p.prmEnd(req)
			switch site {
			case "AlarmAck":
				waitAR(t, d, req.AR.ARUUID, ARStateData)
				p.acknowledging(req, resp)
				_ = d.SendAlarm(ctx, Alarm{Type: pnio.AlarmProcess, Slot: 1, Subslot: 1})
			case "ReadRecord", "Authorize", "Events":
				waitAR(t, d, req.AR.ARUUID, ARStateData)
				_, _ = p.rc.Read(ctx, req.AR.ARUUID, userRecord, 0)
			case "WriteRecord":
				waitAR(t, d, req.AR.ARUUID, ARStateData)
				_ = p.rc.Write(ctx, req.AR.ARUUID, userRecord, []byte{1})
			}
			select {
			case err := <-aborted:
				if err != nil {
					t.Fatalf("AbortAR: %v", err)
				}
			case <-time.After(failSafe):
				t.Fatal("AbortAR did not return")
			}
			select {
			case u := <-h.closed:
				if u != req.AR.ARUUID {
					t.Fatalf("AR %s closed", u)
				}
			case <-time.After(failSafe):
				t.Fatal("the AR did not close")
			}
			if r, _ := h.reason(req.AR.ARUUID); r != pnio.AbortUser {
				t.Errorf("close reason %s", r)
			}
			within(t, closeDevice(d), "Close")
		})
	}
}

// TestAbortARIsARequest: AbortAR returns once the abort is admitted;
// from then on the AR refuses records and alarms, and its done channel
// closes when the teardown has released it. A second request joins the
// first, and an unknown AR is reported.
func TestAbortARIsARequest(t *testing.T) {
	n := newNet(t)
	h := newRecHandler()
	d, _ := n.device(h)
	gate := make(chan struct{})
	d.teardownHook = func(*ar) { <-gate }
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	done, err := d.AbortARDone(req.AR.ARUUID)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
		t.Fatal("done before the teardown ran")
	default:
	}
	// Admitted: the AR is refused, though its release has not happened.
	ctx, cancel := context.WithTimeout(context.Background(), failSafe)
	defer cancel()
	_, err = p.rc.Read(ctx, req.AR.ARUUID, userRecord, 0)
	wantStatus(t, err, pnio.Code1CMRPC, pnio.CMRPCARUUIDUnknown)
	if err := d.SendAlarm(ctx, Alarm{Type: pnio.AlarmProcess, Slot: 1, Subslot: 1}); !errors.Is(err, profinet.ErrInvalidState) {
		t.Fatalf("alarm to an aborting AR: %v", err)
	}
	if st, ok := arState(d, req.AR.ARUUID); !ok || st != ARStateData {
		t.Fatalf("ARs reports %s, %v while the release is pending", st, ok)
	}
	if again, err := d.AbortARDone(req.AR.ARUUID); err != nil || again != done {
		t.Fatalf("second request: %v, same done %v", err, again == done)
	}
	close(gate)
	within(t, done, "the release")
	if _, ok := arState(d, req.AR.ARUUID); ok {
		t.Fatal("the AR is listed after its release")
	}
	if err := d.AbortAR(req.AR.ARUUID); !errors.Is(err, profinet.ErrNotFound) {
		t.Fatalf("AbortAR of a released AR: %v", err)
	}
}

// countMetrics counts the aborts the device reports.
type countMetrics struct {
	profinet.NopMetrics
	aborts atomic.Int32
}

func (m *countMetrics) OnAbort(string, error) { m.aborts.Add(1) }

// TestConcurrentAbortsOneTeardown: AbortAR, the data hold watchdog, the
// controller's ERR PDU, a release and Close at once run one teardown:
// one Closed report, one abort reported, the FrameID released once.
func TestConcurrentAbortsOneTeardown(t *testing.T) {
	n := newNet(t)
	h := newSiteHandler("")
	met := &countMetrics{}
	d, _ := n.device(h, func(c *Config) { c.Metrics = met })
	var teardowns atomic.Int32
	d.teardownHook = func(*ar) { teardowns.Add(1) }
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	d.mu.Lock()
	a := d.ars[req.AR.ARUUID]
	d.mu.Unlock()
	reasons := []pnio.AbortReason{pnio.AbortUser, pnio.AbortConsumerDHT, pnio.AbortAlarmInd, 0, pnio.AbortDeactivated}
	var mu sync.Mutex
	var dones []<-chan struct{}
	leakcheck.Together(len(reasons), func(i int) {
		done := d.requestAbort(a, reasons[i], i != 3)
		mu.Lock()
		dones = append(dones, done)
		mu.Unlock()
	})
	for _, done := range dones {
		if done != a.done {
			t.Fatal("a request got another done channel")
		}
	}
	within(t, a.done, "the release")
	within(t, closeDevice(d), "Close")
	if got := teardowns.Load(); got != 1 {
		t.Fatalf("%d teardowns", got)
	}
	select {
	case <-h.closed:
	default:
		t.Fatal("no Closed report")
	}
	select {
	case u := <-h.closed:
		t.Fatalf("a second Closed report for %s", u)
	default:
	}
	if st := h.states(req.AR.ARUUID); st[len(st)-1] != ARStateClosed || slices.Index(st, ARStateClosed) != len(st)-1 {
		t.Fatalf("transitions %v", st)
	}
	if got := met.aborts.Load(); got > 1 {
		t.Fatalf("%d aborts reported", got)
	}
}

// TestNewIncarnationKeepsItsResources: an abort request for an AR that is
// released already (a late watchdog, a second AbortAR through an old
// reference) leaves the new AR with the same ARUUID alone: its entry,
// FrameID, alarm endpoints and submodules stay.
func TestNewIncarnationKeepsItsResources(t *testing.T) {
	n := newNet(t)
	d, _ := n.device(newRecHandler())
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	d.mu.Lock()
	old := d.ars[req.AR.ARUUID]
	d.mu.Unlock()
	d.abort(old, pnio.AbortUser, true)
	p2 := n.peer(d, "192.168.0.3", true)
	req2 := p2.ioCAR()
	req2.AR.ARUUID = req.AR.ARUUID
	resp2 := p2.establish(req2)
	d.mu.Lock()
	cur := d.ars[req.AR.ARUUID]
	d.mu.Unlock()
	if cur == nil || cur == old {
		t.Fatal("no new incarnation")
	}
	frameID := cur.consumer.FrameID()
	d.abort(old, pnio.AbortConsumerDHT, true)
	d.mu.Lock()
	entry, holder := d.ars[req.AR.ARUUID], d.frameIDs[frameID]
	d.mu.Unlock()
	if entry != cur || holder != cur {
		t.Fatalf("after the old AR's abort: entry %p, FrameID 0x%04X held by %p, want %p", entry, frameID, holder, cur)
	}
	if o := d.ownerOf(1, 1); o != cur {
		t.Fatal("the new AR lost its submodule")
	}
	if cur.currentState() != ARStateData {
		t.Fatalf("the new AR is %s", cur.currentState())
	}
	ctx, cancel := context.WithTimeout(context.Background(), failSafe)
	defer cancel()
	// Its alarm endpoints are open: an alarm reaches its controller.
	p2.acknowledging(req2, resp2)
	if err := d.SendAlarm(ctx, Alarm{Type: pnio.AlarmProcess, Slot: 1, Subslot: 1}); err != nil {
		t.Fatalf("alarm to the new AR: %v", err)
	}
}

// TestRerunWaitsForTheRelease: a Connect that replaces an AR whose abort
// is admitted waits for its release, then takes its submodules.
func TestRerunWaitsForTheRelease(t *testing.T) {
	n := newNet(t)
	d, _ := n.device(newRecHandler())
	gate := make(chan struct{})
	var held sync.Once
	entered := make(chan struct{})
	d.teardownHook = func(*ar) {
		held.Do(func() {
			close(entered)
			<-gate
		})
	}
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	p.establish(req)
	if err := d.AbortAR(req.AR.ARUUID); err != nil {
		t.Fatal(err)
	}
	within(t, entered, "the teardown")
	connected := make(chan error, 1)
	go func() {
		_, err := p.connect(req)
		connected <- err
	}()
	// The rerun is in progress, waiting for the release.
	eventually(t, failSafe, "the rerun", func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.connecting[req.AR.ARUUID]
	})
	close(gate)
	select {
	case err := <-connected:
		if err != nil {
			t.Fatalf("rerun: %v", err)
		}
	case <-time.After(failSafe):
		t.Fatal("the rerun did not end")
	}
	d.mu.Lock()
	a := d.ars[req.AR.ARUUID]
	d.mu.Unlock()
	if a == nil || d.ownerOf(1, 1) != a {
		t.Fatal("the rerun does not own its submodules")
	}
}

// blockHandler holds the Handler method named site until gate closes.
type blockHandler struct {
	NopHandler
	site    string
	entered chan struct{}
	gate    chan struct{}
	once    sync.Once
}

func (h *blockHandler) hold(site string) {
	if site != h.site {
		return
	}
	h.once.Do(func() { close(h.entered) })
	<-h.gate
}

func (h *blockHandler) ReadRecord(context.Context, RecordRequest) ([]byte, error) {
	h.hold("ReadRecord")
	return []byte{1}, nil
}

func (h *blockHandler) AlarmAck(ARInfo, pnio.AlarmAck) { h.hold("AlarmAck") }

func (h *blockHandler) StateChanged(_ ARInfo, _, to ARState) {
	if to == ARStateClosed {
		h.hold("StateChanged")
	}
}

// blockStore holds Save until gate closes.
type blockStore struct {
	entered chan struct{}
	gate    chan struct{}
	once    sync.Once
}

func (s *blockStore) Load(context.Context, string) ([]byte, error) {
	return nil, errors.New("empty")
}

func (s *blockStore) Delete(context.Context, string) error { return nil }

func (s *blockStore) Save(context.Context, string, []byte) error {
	s.once.Do(func() { close(s.entered) })
	<-s.gate
	return nil
}

// TestCloseAbandonsABlockedCallback (C1, C11): Close returns within its
// bound while a Handler method, a decision or a store blocks on a device
// goroutine. The callback is then the only goroutine left, counted as
// abandoned; once it returns nothing is left and the count is back to
// zero. Its late result changes nothing.
func TestCloseAbandonsABlockedCallback(t *testing.T) {
	for _, site := range []string{"ReadRecord", "AlarmAck", "StateChanged", "Authorize", "Save"} {
		t.Run(site, func(t *testing.T) {
			before := leakcheck.Snapshot()
			var d *Device
			gate := make(chan struct{})
			released := false
			release := func() {
				if !released {
					released = true
					close(gate)
				}
			}
			defer release()
			t.Run("close", func(t *testing.T) {
				n := newNet(t)
				h := &blockHandler{site: site, entered: make(chan struct{}), gate: gate}
				st := &blockStore{entered: h.entered, gate: gate}
				d, _ = n.device(h, func(c *Config) {
					c.CloseTimeout = 50 * time.Millisecond
					if site == "Save" {
						c.Store = st
					}
					if site == "Authorize" {
						c.Authorize = func(_ context.Context, r Request) error {
							if r.Op == OpRead {
								h.hold("Authorize")
							}
							return nil
						}
						h.site = "Authorize"
					}
				})
				p := n.peer(d, "192.168.0.2", true)
				req := p.ioCAR()
				resp := p.establish(req)
				ctx, cancel := context.WithTimeout(context.Background(), failSafe)
				defer cancel()
				switch site {
				case "ReadRecord", "Authorize":
					go func() { _, _ = p.rc.Read(ctx, req.AR.ARUUID, userRecord, 0) }()
				case "AlarmAck":
					p.acknowledging(req, resp)
					go func() { _ = d.SendAlarm(ctx, Alarm{Type: pnio.AlarmProcess, Slot: 1, Subslot: 1}) }()
				case "StateChanged":
					go func() { _ = d.AbortAR(req.AR.ARUUID) }()
				case "Save":
					go func() { _ = d.writeIM(func(m *IMData) { m.IM1.TagFunction = "late" }) }()
				}
				within(t, h.entered, "the callback")
				within(t, closeDevice(d), "Close")
				s := d.Stats().Callbacks
				if site == "StateChanged" {
					// Reported on the observation goroutine.
					if s.Observations.Abandoned != 1 || s.AbandonedTotal != 0 {
						t.Fatalf("callbacks after Close %+v, want the observation abandoned", s)
					}
				} else if s.Abandoned != 1 || s.AbandonedTotal != 1 {
					t.Fatalf("callbacks after Close %+v, want the one abandoned", s)
				}
			})
			// The network and the peer are closed: the callback is the
			// only goroutine left.
			isCallback := func(g leakcheck.Goroutine) bool {
				return strings.Contains(g.Stack, "device.(*blockHandler).hold") || strings.Contains(g.Stack, "device.(*blockStore).Save")
			}
			leaked, callbacks := leakcheck.Abandoned(before, leakcheck.Grace, isCallback)
			if len(leaked) != 0 || len(callbacks) != 1 {
				t.Fatalf("after Close: %d callbacks, leaked %s", len(callbacks), leakcheck.Report(leaked))
			}
			release()
			if left := leakcheck.Wait(before, leakcheck.Grace); len(left) != 0 {
				t.Fatalf("after the callback returned: %s", leakcheck.Report(left))
			}
			want := uint64(1)
			if site == "StateChanged" {
				want = 0
			}
			if s := d.Stats().Callbacks; s.Running != 0 || s.Abandoned != 0 || s.AbandonedTotal != want {
				t.Fatalf("callbacks after the release %+v", s)
			}
			if site == "Save" {
				d.mu.Lock()
				tag := d.im.IM1.TagFunction
				d.mu.Unlock()
				if tag == "late" {
					t.Fatal("an abandoned save was applied")
				}
			}
		})
	}
}

// TestCloseFromCallbacks (C4): Close called from a Handler method (on the
// RPC worker, the alarm goroutine, the transition reporter, the PrmEnd
// goroutine), from Authorize or from Events returns within its bound; so
// does the callback.
func TestCloseFromCallbacks(t *testing.T) {
	for _, site := range []string{"AlarmAck", "ReadRecord", "WriteRecord", "PrmEnd", "StateChanged", "Authorize", "Events"} {
		t.Run(site, func(t *testing.T) {
			n := newNet(t)
			h := newSiteHandler(site)
			var d *Device
			returned := make(chan struct{})
			h.do = func(ARInfo) {
				_ = d.Close()
				close(returned)
			}
			d, _ = n.device(h, func(c *Config) {
				c.CloseTimeout = 50 * time.Millisecond
				c.Authorize = func(_ context.Context, r Request) error {
					if r.Op == OpRead {
						h.at("Authorize", r.AR)
					}
					return nil
				}
				c.Events = func(e Event) {
					if e.Op == OpRead {
						h.at("Events", ARInfo{UUID: e.ARUUID})
					}
				}
			})
			p := n.peer(d, "192.168.0.2", true)
			req := p.ioCAR()
			ctx, cancel := context.WithTimeout(context.Background(), failSafe)
			defer cancel()
			resp, err := p.connect(req)
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = p.prmEnd(req) }()
			if site != "PrmEnd" && site != "StateChanged" {
				waitAR(t, d, req.AR.ARUUID, ARStateData)
			}
			switch site {
			case "AlarmAck":
				p.acknowledging(req, resp)
				go func() { _ = d.SendAlarm(ctx, Alarm{Type: pnio.AlarmProcess, Slot: 1, Subslot: 1}) }()
			case "ReadRecord", "Authorize", "Events":
				go func() { _, _ = p.rc.Read(ctx, req.AR.ARUUID, userRecord, 0) }()
			case "WriteRecord":
				go func() { _ = p.rc.Write(ctx, req.AR.ARUUID, userRecord, []byte{1}) }()
			}
			within(t, returned, "Close from "+site)
			if len(d.ARs()) != 0 {
				t.Fatal("ARs left after Close")
			}
		})
	}
}

// TestAlarmDataAfterAdmission: an alarm DATA PDU of an AR whose abort was
// admitted is not taken: no activity, no AlarmAck.
func TestAlarmDataAfterAdmission(t *testing.T) {
	n := newNet(t)
	h := newRecHandler()
	d, _ := n.device(h)
	a := &ar{d: d, ackWait: map[ackKey]chan pnio.AlarmAck{}}
	a.ended.Store(true)
	ack := pnio.AckFor(&pnio.AlarmNotification{}, pnio.Status{})
	d.alarmData(a, ack.Append(nil))
	if !a.lastActivity.IsZero() {
		t.Fatal("the PDU counted as activity")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.acks) != 0 {
		t.Fatalf("AlarmAck reported: %v", h.acks)
	}
}

// TestAlarmWaitingAtAdmission: an alarm that waits for the one before it
// of its priority when the AR's abort is admitted is not sent: it returns
// ErrAborted at once, while the teardown has not yet closed the
// endpoints, instead of being transmitted and waiting for an AlarmAck
// nobody delivers.
func TestAlarmWaitingAtAdmission(t *testing.T) {
	n := newNet(t)
	d, _ := n.device(newRecHandler())
	gate := make(chan struct{})
	d.teardownHook = func(*ar) { <-gate }
	defer close(gate)
	p := n.peer(d, "192.168.0.2", true)
	req := p.ioCAR()
	resp := p.establish(req)
	sent := make(chan struct{}, 1)
	p.openAlarms(req, resp, func(bool, pnio.AlarmNotification, *alarm.Endpoint) { sent <- struct{}{} })
	d.mu.Lock()
	a := d.ars[req.AR.ARUUID]
	d.mu.Unlock()
	// The alarm before it holds the priority.
	a.mu.Lock()
	a.alarmSem[1] = make(chan struct{}, 1)
	sem := a.alarmSem[1]
	a.mu.Unlock()
	sem <- struct{}{}
	res := make(chan error, 1)
	go func() {
		_, err := d.sendAlarmSeq(context.Background(), a, Alarm{High: true, Type: pnio.AlarmProcess, Slot: 1, Subslot: 1}, 0x10, 0x11)
		res <- err
	}()
	if err := d.AbortAR(req.AR.ARUUID); err != nil {
		t.Fatal(err)
	}
	<-sem // the alarm before it ends with the AR
	select {
	case err := <-res:
		if !errors.Is(err, profinet.ErrAborted) || errors.Is(err, errAlarmOutstanding) {
			t.Fatalf("err %v", err)
		}
	case <-time.After(failSafe):
		t.Fatal("the alarm waits")
	}
	select {
	case <-sent:
		t.Fatal("an alarm was sent after the abort was admitted")
	default:
	}
}
