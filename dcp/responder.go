// SPDX-License-Identifier: MIT

package dcp

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/ethernet"
	"github.com/otfabric/go-profinet/internal/guard"
	"github.com/otfabric/go-profinet/internal/hook"
	"github.com/otfabric/go-profinet/internal/logx"
	"github.com/otfabric/go-profinet/l2"
)

// Station is what a [Responder] answers for: the device's identity and the
// effect of Set requests. An IO-Device implements it. The responder
// answers Identify, Get and Hello from a snapshot of the identity, never
// by calling Identity on its goroutine: NewResponder takes the snapshot
// on the caller's goroutine, the Set goroutine takes it again after each
// Set request, and [Responder.SetIdentity] replaces it when the identity
// changes otherwise. The Set methods (and SetGuard.RejectSets) are
// called on the responder's Set goroutine, one Set request at a time:
// the responder goes on answering Identify and Get while they run, and
// refuses another requester's Set with BlockErrorResource until the Set
// in progress is answered. Close stops waiting for a Set method still
// running: it is abandoned, counted in ResponderStats.Callbacks until it
// returns.
type Station interface {
	// Identity returns the current identity.
	Identity() Identity

	// SetName assigns (or with an empty name removes) the station name.
	SetName(name string, permanent bool) BlockError
	// SetIP assigns (or with a zero suite removes) the IP suite.
	SetIP(s IPSuite, permanent bool) BlockError
	// Signal flashes the signal LED.
	Signal() BlockError
	// ResetToFactory resets the device; mode is one of the Reset* values.
	ResetToFactory(mode uint16) BlockError
}

// DHCPSetter is implemented by a [Station] that accepts a DCP Set of the
// DHCP options (option 3). A responder whose station does not implement
// it refuses such a Set with BlockErrorOptionUnsupported, as p-net answers
// a Set of a block it only reports (DeviceInitiative). go-profinet has no
// DHCP client: the station decides what a DHCP option means for the
// operating system's addressing.
type DHCPSetter interface {
	// SetDHCP stores (and applies) one DHCP option; p.Code is the
	// block's suboption.
	SetDHCP(p DHCPParameter, permanent bool) BlockError
}

// SetGuard is implemented by a [Station] that refuses DCP Set requests
// as a whole at times. An IO-Device does while an AR exists whose
// controller set RejectDCPsetRequests in its ARProperties
// (pnio.ARPropRejectDCPSet, one capability of PROFINET Security Class 1,
// not the class).
//
// While RejectSets reports true, the responder refuses every Set block
// but Control/Signal with BlockErrorSetNotPossible, the transaction
// brackets Control/Start and Control/Stop included, before
// Policy.Authorize and the station see it, and audits it as
// AuditRejectedByAR. That is what p-net does (src/common/pf_dcp.c of
// p-net 67301c5fc7, pf_dcp_reject_set_requests and its caller: "Reject
// all set requests except signal LED when an AR with
// reject_dcp_set_requests property set is active"); PI's Security Class 1
// guideline was not read, so refusing the brackets is an interoperability
// interpretation pending PI's normative text. It concerns DCP Set
// transaction control only: a refused bracket has no effect, neither
// opening a transaction that would hold the device against other
// requesters nor closing one. Identify and Get are answered as before.
type SetGuard interface {
	// RejectSets reports whether Set requests are refused now. It is
	// called on the responder's Set goroutine, once per Set request.
	RejectSets() bool
}

// ResponderOptions configure a [Responder].
type ResponderOptions struct {
	// Logger receives diagnostics, on a goroutine of the responder through
	// a bounded queue (profinet.Logger), so that none of its goroutines
	// waits for it. nil logs nothing.
	Logger profinet.Logger
	// NoResponseDelay answers Identify requests at once instead of
	// spreading the response over the requested delay. For tests.
	NoResponseDelay bool
	// MaxPendingIdentify bounds the delayed Identify responses waiting to
	// be sent. Zero means 16.
	MaxPendingIdentify int
	// Policy restricts the responder: read-only, rate limits, audit
	// events. The zero value restricts nothing.
	Policy Policy
}

// ResponderStats are the counters of a [Responder].
type ResponderStats struct {
	Identify, Get, Set, Malformed, Ignored uint64
	// RateLimited counts the Identify responses and Set requests dropped
	// by the policy's rate limits; Refused the Set blocks refused, by the
	// read-only mode, the station, another requester's open Set
	// transaction or another requester's Set still in progress.
	RateLimited, Refused uint64
	// Hello is the number of DCP Hello requests sent.
	Hello uint64
	// IdentityFailed counts the calls of Station.Identity after a Set
	// that panicked, ended their goroutine or that Close stopped waiting
	// for: the responder answers with the snapshot it had.
	IdentityFailed uint64
	// Callbacks counts the policy's decisions (Policy.Authorize) and the
	// station's Set methods that run, and those the responder stopped
	// waiting for when it closed; Callbacks.Observations counts the
	// Policy.Audit calls and Callbacks.Log the log entries.
	Callbacks profinet.CallbackStats
}

// Responder answers DCP requests for one [Station] on a port.
type Responder struct {
	mux     *l2.Mux
	sub     *l2.Subscription
	station Station
	opts    ResponderOptions
	log     profinet.Logger
	delay   time.Duration

	identify, get, set, malformed, ignored, hellos atomic.Uint64
	identityFailed                                 atomic.Uint64
	// ident is the snapshot of the station's identity that Identify, Get
	// and Hello answer with; live, set by the device through
	// hook.DCPLiveIdentity, is the library's own identity function, which
	// does not block and is called instead.
	ident                atomic.Pointer[Identity]
	live                 atomic.Pointer[func() Identity]
	rateLimited, refused atomic.Uint64
	pendingIdentify      atomic.Int32

	// identifyLim and setLim are the policy's rate limits (nil: none);
	// only the run goroutine uses them.
	identifyLim, setLim *limiter

	// txMu guards txSrc, txUntil and the Set in progress (setSrc,
	// setXid, setting).
	txMu sync.Mutex
	// txSrc is the requester of an open Set transaction (a Start
	// Transaction block without its End Transaction yet) and txUntil its
	// end (txFor after the requester's last Set): the Sets of other
	// sources are refused until then.
	txSrc   ethernet.MAC
	txUntil time.Time
	txFor   time.Duration
	// setting is set while a Set request runs on its goroutine, from
	// setSrc with transaction ID setXid.
	setting bool
	setSrc  ethernet.MAC
	setXid  uint32

	// lane, when the responder owns one, delivers its log entries; audits
	// delivers Policy.Audit (nil without one).
	lane   *logx.Lane
	audits *guard.Queue[func()]

	// helloMu guards the running Hello sequence (see StartHello).
	helloMu   sync.Mutex
	helloStop context.CancelFunc
	helloDone chan struct{}
	helloLast time.Time
	helloXid  uint32

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once
	// exec runs the policy's callbacks; Close stops waiting for them.
	exec *guard.Exec
}

// NewResponder starts answering DCP requests on mux.
func NewResponder(mux *l2.Mux, station Station, opts ResponderOptions) (*Responder, error) {
	if opts.MaxPendingIdentify <= 0 {
		opts.MaxPendingIdentify = 16
	}
	pol, err := opts.Policy.normalize()
	if err != nil {
		return nil, err
	}
	opts.Policy = pol
	lane, log := logx.Owned(opts.Logger)
	sub, err := mux.SubscribeSelector(l2.Selector{FrameIDs: []l2.FrameIDRange{{First: FrameIDGetSet, Last: FrameIDIdentifyRequest}}}, 64)
	if err != nil {
		logx.CloseOwned(lane, 0)
		return nil, err
	}
	id := cloneIdentity(station.Identity())
	ctx, cancel := context.WithCancel(context.Background())
	r := &Responder{mux: mux, sub: sub, station: station, opts: opts, log: log, lane: lane, ctx: ctx, cancel: cancel, txFor: transactionHold, exec: guard.NewExec(),
		identifyLim: newLimiter(pol.IdentifyLimit, pol.Sources), setLim: newLimiter(pol.SetLimit, pol.Sources)}
	r.ident.Store(&id)
	if pol.Audit != nil {
		r.audits = guard.NewFuncQueue(0, func(err error) { log.Warnf("dcp: Audit: %v", err) })
	}
	// The spread of Identify responses: a fixed fraction of the window,
	// derived from the MAC address as IEC 61158-6-10 suggests.
	r.delay = identifyDelay(mux.HardwareAddr())
	r.wg.Add(1)
	go r.run(ctx)
	return r, nil
}

// identifyDelay is the spread of Identify responses for the MAC address
// m: its 32-bit FNV-1a hash (the algorithm of hash/fnv's New32a, computed
// here so that no hash.Hash error needs discarding) modulo 1000, in units
// of 10 µs.
func identifyDelay(m ethernet.MAC) time.Duration {
	const offset32, prime32 = 2166136261, 16777619
	h := uint32(offset32)
	for _, c := range m {
		h ^= uint32(c)
		h *= prime32
	}
	return time.Duration(h%1000) * time.Microsecond * 10
}

// Stats returns a snapshot of the counters.
func (r *Responder) Stats() ResponderStats {
	return ResponderStats{
		Identify:  r.identify.Load(),
		Get:       r.get.Load(),
		Set:       r.set.Load(),
		Malformed: r.malformed.Load(),
		Ignored:   r.ignored.Load(),
		Hello:     r.hellos.Load(),
		Callbacks: r.callbacks(),

		IdentityFailed: r.identityFailed.Load(),

		RateLimited: r.rateLimited.Load(),
		Refused:     r.refused.Load(),
	}
}

// SetIdentity replaces the identity the responder answers Identify, Get
// and Hello with (its MAC address is the port's, whatever id says). Call
// it when the station's identity changes other than by a DCP Set, after
// which the responder takes it again itself. It keeps a copy.
func (r *Responder) SetIdentity(id Identity) {
	id = cloneIdentity(id)
	r.ident.Store(&id)
}

// identity returns the identity to answer with: the library's own
// function when the device registered one, the snapshot otherwise. The
// caller may change the copy's fields but not its slices' elements.
func (r *Responder) identity() Identity {
	if f := r.live.Load(); f != nil {
		return (*f)()
	}
	return *r.ident.Load()
}

// refreshIdentity takes the station's identity again after a Set, on
// the Set goroutine; one that fails or that Close stops waiting for
// leaves the snapshot as it was and is counted.
func (r *Responder) refreshIdentity() {
	if r.live.Load() != nil {
		return
	}
	id, err := guard.Do(r.exec, nil, r.station.Identity)
	if err != nil {
		r.identityFailed.Add(1)
		if !errors.Is(err, guard.ErrAbandoned) && !errors.Is(err, guard.ErrStopped) {
			r.log.Warnf("dcp: station identity: %v", err)
		}
		return
	}
	id = cloneIdentity(id)
	r.ident.Store(&id)
}

// cloneIdentity returns a copy of id that shares no memory with it.
func cloneIdentity(id Identity) Identity {
	if id.DHCP != nil {
		d := make([]DHCPParameter, len(id.DHCP))
		for i, p := range id.DHCP {
			d[i] = DHCPParameter{Code: p.Code, Data: append([]byte(nil), p.Data...)}
		}
		id.DHCP = d
	}
	id.Options = append([]BlockID(nil), id.Options...)
	return id
}

// callbacks returns the counts of the application code the responder
// runs.
func (r *Responder) callbacks() profinet.CallbackStats {
	s := r.exec.Stats()
	s.Observations = r.audits.Stats()
	s.Log = logx.StatsOf(r.lane)
	return s
}

// closeTimeout bounds how long Close waits for the audit events and log
// entries still queued.
const closeTimeout = time.Second

// Close stops the responder. It is safe to call more than once and from
// multiple goroutines. It does not wait for a Policy.Authorize, a Set
// method or an Identity call of the Station still running: that callback is abandoned
// (counted in Stats().Callbacks until it returns) and what it returns is
// discarded, so Close may be called from it. It waits at most one second
// for the Policy.Audit calls and log entries still queued; past it, the
// call in progress is abandoned and the rest dropped, both counted.
func (r *Responder) Close() error {
	r.once.Do(func() {
		r.exec.Stop()
		// Under helloMu: StartHello starts no sequence after this.
		r.helloMu.Lock()
		r.cancel()
		r.helloMu.Unlock()
		r.sub.Close()
		r.wg.Wait()
		end := time.Now().Add(closeTimeout)
		r.audits.Close(time.Until(end))
		logx.CloseOwned(r.lane, time.Until(end))
	})
	return nil
}

func (r *Responder) run(ctx context.Context) {
	defer r.wg.Done()
	own := r.mux.HardwareAddr()
	for {
		ef, err := r.sub.Recv(ctx)
		if err != nil {
			return
		}
		f, err := Decode(ef.Payload)
		if err != nil {
			r.malformed.Add(1)
			r.log.Debugf("dcp: drop request from %s: %v", ef.Src, err)
			continue
		}
		if f.Type != TypeRequest {
			continue
		}
		switch {
		case f.FrameID == FrameIDIdentifyRequest && f.Service == ServiceIdentify:
			r.handleIdentify(ctx, ef.Src, &f)
		case f.FrameID == FrameIDGetSet && ef.Dst == own && f.Service == ServiceGet:
			r.get.Add(1)
			r.handleGet(ctx, ef.Src, &f)
		case f.FrameID == FrameIDGetSet && ef.Dst == own && f.Service == ServiceSet:
			if !r.admit(r.setLim, ef.Src, ServiceSet) {
				continue
			}
			r.set.Add(1)
			r.startSet(ctx, ef.Src, &f)
		case f.FrameID == FrameIDGetSet && ef.Dst == own:
			r.audit(AuditEvent{Source: ef.Src, Service: f.Service, Outcome: AuditUnsupported})
			r.reply(ctx, ef.Src, &Frame{FrameID: FrameIDGetSet, Service: f.Service, Type: TypeResponseUnsupported, Xid: f.Xid})
		default:
			r.ignored.Add(1)
		}
	}
}

// transactionHold bounds a Set transaction: a requester that sent a Start
// Transaction block (Control option, suboption 1) and no End Transaction
// (suboption 2) holds the device for this long after its last Set. The
// value is the 3 s "client hold time" that rt-labs p-net uses
// (PF_DCP_SAM_TIMEOUT, citing the PROFINET services specification,
// 6.3.11.2.2); go-profinet applies it only to an open transaction, not
// after every Get or Set as p-net does.
const transactionHold = 3 * time.Second

// startSet hands a Set request to the Set goroutine, unless it falls in
// another requester's open transaction or another Set runs: it is then
// refused at once. A retransmission of the Set in progress (same source
// and transaction ID) is ignored: the Set's answer answers it.
func (r *Responder) startSet(ctx context.Context, src ethernet.MAC, f *Frame) {
	r.txMu.Lock()
	inTx := src != r.txSrc && time.Now().Before(r.txUntil)
	holder := r.txSrc
	running, retransmit := r.setting, r.setting && r.setSrc == src && r.setXid == f.Xid
	if !inTx && !running {
		r.setting, r.setSrc, r.setXid = true, src, f.Xid
	}
	r.txMu.Unlock()
	switch {
	case retransmit:
		r.ignored.Add(1)
	case inTx:
		r.log.Debugf("dcp: refuse Set from %s: transaction of %s", src, holder)
		r.refuseSet(ctx, src, f)
	case running:
		r.log.Debugf("dcp: refuse Set from %s: another Set in progress", src)
		r.refuseSet(ctx, src, f)
	default:
		// The frame is valid until the next Recv: the Set goroutine
		// gets a copy.
		cp := cloneFrame(f)
		r.wg.Go(func() {
			// The Set ends before it is answered: the requester's next
			// Set, sent on the answer, finds none in progress.
			ended := false
			end := func() {
				if !ended {
					ended = true
					r.txMu.Lock()
					r.setting = false
					r.txMu.Unlock()
				}
			}
			defer end()
			resp := r.handleSet(ctx, src, cp)
			// The answer follows the new identity: an Identify sent on
			// it finds the name or address just set.
			r.refreshIdentity()
			end()
			r.reply(ctx, src, resp)
		})
	}
}

// cloneFrame returns a copy of f that shares no memory with it.
func cloneFrame(f *Frame) *Frame {
	cp := *f
	cp.Blocks = make([]Block, len(f.Blocks))
	for i, b := range f.Blocks {
		b.Data = append([]byte(nil), b.Data...)
		cp.Blocks[i] = b
	}
	return &cp
}

// refuseSet answers a Set that falls in another requester's transaction,
// or that arrives while another Set runs: every block gets a
// Control/Response with BlockError 4 (resource error), so that the
// requester fails at once instead of waiting for a response. Get,
// Identify and the requester holding the transaction are answered as
// usual. The DCP block error values are those of IEC 61158-6-10 as
// Wireshark's PN-DCP dissector names them; the choice of resource error
// for a device that is busy with another requester is go-profinet's.
func (r *Responder) refuseSet(ctx context.Context, src ethernet.MAC, f *Frame) {
	resp := &Frame{FrameID: FrameIDGetSet, Service: ServiceSet, Type: TypeResponseSuccess, Xid: f.Xid}
	for _, b := range f.Blocks {
		r.refused.Add(1)
		r.audit(AuditEvent{Source: src, Service: ServiceSet, Block: b.ID, Qualifier: b.Info, Outcome: AuditRefused, Error: BlockErrorResource})
		resp.Blocks = append(resp.Blocks, Block{ID: CtrlResponse, Data: AppendControlResponse(nil, ControlResponse{Block: b.ID, Error: BlockErrorResource})})
	}
	r.reply(ctx, src, resp)
}

// extend extends the open transaction of src, if src holds one: any Set
// of the holder does.
func (r *Responder) extend(src ethernet.MAC) {
	r.txMu.Lock()
	defer r.txMu.Unlock()
	if now := time.Now(); src == r.txSrc && now.Before(r.txUntil) {
		r.txUntil = now.Add(r.txFor)
	}
}

// bracket follows a Start or End Transaction block of a Set from src that
// was answered without error, in the order of the request: a Start opens
// (or restarts) the transaction of src, an End closes it. A bracket that
// was refused (while a [SetGuard] rejects Sets) has no effect: it neither
// holds the device against other requesters nor ends their transaction.
func (r *Responder) bracket(src ethernet.MAC, id BlockID) {
	r.txMu.Lock()
	defer r.txMu.Unlock()
	switch id {
	case CtrlStart:
		r.txSrc, r.txUntil = src, time.Now().Add(r.txFor)
	case CtrlStop:
		r.txSrc, r.txUntil = ethernet.MAC{}, time.Time{}
	default: // other blocks leave the transaction as it is
	}
}

// matches reports whether the identity matches every filter block.
func matches(id *Identity, filter []Block) bool {
	if len(filter) == 0 {
		return false
	}
	for _, fb := range filter {
		switch fb.ID {
		case AllSelector:
		case DeviceAlias:
			if id.Alias == "" || id.Alias != string(fb.Data) {
				return false
			}
		case IPMAC:
			if !bytes.Equal(fb.Data, id.MAC[:]) {
				return false
			}
		default:
			b, ok := id.Block(fb.ID)
			if !ok || !bytes.Equal(b.Data, fb.Data) {
				return false
			}
		}
	}
	return true
}

func (r *Responder) handleIdentify(ctx context.Context, src ethernet.MAC, f *Frame) {
	id := r.identity()
	id.MAC = r.mux.HardwareAddr()
	if !matches(&id, f.Blocks) {
		r.ignored.Add(1)
		return
	}
	if !r.admit(r.identifyLim, src, ServiceIdentify) {
		return
	}
	r.identify.Add(1)
	resp := &Frame{FrameID: FrameIDIdentifyResponse, Service: ServiceIdentify, Type: TypeResponseSuccess, Xid: f.Xid, Blocks: id.Blocks()}
	delay := time.Duration(0)
	if f.ResponseDelay > 1 && !r.opts.NoResponseDelay {
		window := time.Duration(f.ResponseDelay) * 10 * time.Millisecond
		delay = r.delay % window
	}
	if delay == 0 {
		r.reply(ctx, src, resp)
		return
	}
	if int(r.pendingIdentify.Load()) >= r.opts.MaxPendingIdentify {
		r.ignored.Add(1)
		return
	}
	r.pendingIdentify.Add(1)
	r.wg.Go(func() {
		defer r.pendingIdentify.Add(-1)
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-t.C:
			r.reply(ctx, src, resp)
		case <-ctx.Done():
		}
	})
}

func (r *Responder) handleGet(ctx context.Context, src ethernet.MAC, f *Frame) {
	id := r.identity()
	id.MAC = r.mux.HardwareAddr()
	resp := &Frame{FrameID: FrameIDGetSet, Service: ServiceGet, Type: TypeResponseSuccess, Xid: f.Xid}
	for _, b := range f.Blocks {
		if b.ID == AllSelector {
			resp.Blocks = append(resp.Blocks, Block{ID: IPMAC, HasInfo: true, Data: append([]byte(nil), id.MAC[:]...)})
			resp.Blocks = append(resp.Blocks, id.Blocks()...)
			continue
		}
		if blk, ok := id.Block(b.ID); ok {
			resp.Blocks = append(resp.Blocks, blk)
			continue
		}
		code := BlockErrorSuboptionUnsupport
		switch b.ID.Option() {
		case OptionIP, OptionDeviceProperties:
		case OptionDHCP:
			// The option is supported when the station reports any DHCP
			// option; a code it does not report is then an unsupported
			// suboption.
			if len(id.DHCP) == 0 {
				code = BlockErrorOptionUnsupported
			}
		default:
			code = BlockErrorOptionUnsupported
		}
		resp.Blocks = append(resp.Blocks, Block{ID: CtrlResponse, Data: AppendControlResponse(nil, ControlResponse{Block: b.ID, Error: code})})
	}
	r.reply(ctx, src, resp)
}

// handleSet runs a Set request on the Set goroutine and returns its
// answer, which the caller sends once the Set no longer counts as in
// progress.
func (r *Responder) handleSet(ctx context.Context, src ethernet.MAC, f *Frame) *Frame {
	// A tool is configuring the device: it no longer announces itself.
	r.stopHelloAsync()
	r.extend(src)
	resp := &Frame{FrameID: FrameIDGetSet, Service: ServiceSet, Type: TypeResponseSuccess, Xid: f.Xid}
	g, guarded := r.station.(SetGuard)
	rejecting := guarded && g.RejectSets()
	for _, b := range f.Blocks {
		outcome := AuditApplied
		var code BlockError
		if r.opts.Policy.ReadOnly && changes(b.ID) {
			outcome, code = AuditReadOnly, BlockErrorSetNotPossible
		} else if rejecting && b.ID != CtrlSignal {
			outcome, code = AuditRejectedByAR, BlockErrorSetNotPossible
		} else if code = r.authorize(ctx, src, b); code != BlockErrorNone {
			outcome = AuditDenied
		} else if code = r.apply(b); code != BlockErrorNone {
			outcome = AuditRefused
		}
		if code != BlockErrorNone {
			r.refused.Add(1)
		} else {
			r.bracket(src, b.ID)
		}
		if b.ID != CtrlStart && b.ID != CtrlStop {
			r.audit(AuditEvent{Source: src, Service: ServiceSet, Block: b.ID, Qualifier: b.Info, Outcome: outcome, Error: code})
		}
		resp.Blocks = append(resp.Blocks, Block{ID: CtrlResponse, Data: AppendControlResponse(nil, ControlResponse{Block: b.ID, Error: code})})
	}
	return resp
}

// authorize asks Policy.Authorize, if set, about a Set block; it returns
// the BlockError of a refusal.
func (r *Responder) authorize(ctx context.Context, src ethernet.MAC, b Block) BlockError {
	f := r.opts.Policy.Authorize
	if f == nil || b.ID == CtrlStart || b.ID == CtrlStop {
		return BlockErrorNone
	}
	req := SetRequest{Source: src, Block: b.ID, Qualifier: b.Info, Data: append([]byte(nil), b.Data...)}
	err, gerr := guard.Do(r.exec, nil, func() error { return f(ctx, req) })
	if gerr != nil {
		logx.Log(ctx, r.log, logx.Warn, "dcp: Set decision failed", "source", src, "block", b.ID, "error", gerr)
		return BlockErrorSetNotPossible
	}
	if err == nil && ctx.Err() != nil {
		// Allowed after the responder closed.
		return BlockErrorSetNotPossible
	}
	if err == nil {
		return BlockErrorNone
	}
	if re, ok := errors.AsType[*RefusalError](err); ok && re.Code != BlockErrorNone {
		return re.Code
	}
	return BlockErrorSetNotPossible
}

// changes reports whether a Set block changes the device: every block but
// the transaction brackets and Signal.
func changes(id BlockID) bool {
	return id != CtrlStart && id != CtrlStop && id != CtrlSignal
}

// admit applies a rate limit to a request from src; a dropped request is
// counted, and audited when it starts an episode.
func (r *Responder) admit(l *limiter, src ethernet.MAC, s ServiceID) bool {
	ok, first := l.allow(src, time.Now())
	if ok {
		return true
	}
	r.rateLimited.Add(1)
	if first {
		r.audit(AuditEvent{Source: src, Service: s, Outcome: AuditRateLimited})
	}
	return false
}

// audit reports an event to the logger, with fields when the logger
// takes them, and queues it for the policy's callback: an event that does
// not fit is dropped and counted (Stats().Callbacks.Observations).
func (r *Responder) audit(e AuditEvent) {
	e.Time = time.Now()
	if fl, ok := r.log.(profinet.FieldLogger); ok {
		kv := []any{"source", e.Source.String(), "service", e.Service.String(), "outcome", e.Outcome.String()}
		if e.Block != 0 {
			kv = append(kv, "block", e.Block.String(), "qualifier", e.Qualifier)
		}
		if e.Error != BlockErrorNone {
			kv = append(kv, "error", e.Error.String())
		}
		fl.InfoKV("dcp audit", kv...)
	} else {
		r.log.Infof("%s", e)
	}
	if f := r.opts.Policy.Audit; f != nil {
		r.audits.Post(func() { f(e) })
	}
}

// call runs a Set method of the station on a goroutine of its own. One
// that panics or ends its goroutine (runtime.Goexit) answers
// BlockErrorSetNotPossible, and the responder goes on; Close stops
// waiting for one still running (it is abandoned).
func (r *Responder) call(f func() BlockError) BlockError {
	code, err := guard.Do(r.exec, nil, f)
	if err != nil {
		if !errors.Is(err, guard.ErrAbandoned) && !errors.Is(err, guard.ErrStopped) {
			r.log.Warnf("dcp: station: %v", err)
		}
		return BlockErrorSetNotPossible
	}
	return code
}

func (r *Responder) apply(b Block) BlockError {
	permanent := b.Info&QualifierPermanent != 0
	switch b.ID {
	case CtrlStart, CtrlStop:
		return BlockErrorNone
	case DeviceName:
		name := string(b.Data)
		if name != "" && ValidateStationName(name) != nil {
			return BlockErrorSetNotPossible
		}
		return r.call(func() BlockError { return r.station.SetName(name, permanent) })
	case IPParameter:
		// Exactly three IPv4 addresses (Wireshark's PN-DCP dissector);
		// DecodeIPSuite reads the first 12 octets of longer blocks, such
		// as a Full IP Suite, which a Set of this suboption must not be.
		if len(b.Data) != ipSuiteLen {
			return BlockErrorSetNotPossible
		}
		s, err := DecodeIPSuite(b.Data)
		if err != nil {
			return BlockErrorSetNotPossible
		}
		if !s.IsZero() && !validSuite(s) {
			return BlockErrorSetNotPossible
		}
		return r.call(func() BlockError { return r.station.SetIP(s, permanent) })
	case CtrlSignal:
		if len(b.Data) < 2 || binary.BigEndian.Uint16(b.Data) != SignalFlashOnce {
			return BlockErrorSetNotPossible
		}
		return r.call(r.station.Signal)
	case CtrlReset:
		return r.call(func() BlockError { return r.station.ResetToFactory(b.Info) })
	case CtrlFactory:
		return r.call(func() BlockError { return r.station.ResetToFactory(ResetAllData) })
	default:
		if b.ID.Option() == OptionDHCP {
			return r.setDHCP(b, permanent)
		}
		switch b.ID.Option() {
		case OptionIP, OptionDeviceProperties, OptionControl:
			return BlockErrorSuboptionUnsupport
		default:
			return BlockErrorOptionUnsupported
		}
	}
}

// setDHCP passes a Set of a DHCP option to the station, if it accepts
// one.
func (r *Responder) setDHCP(b Block, permanent bool) BlockError {
	ds, ok := r.station.(DHCPSetter)
	if !ok {
		return BlockErrorOptionUnsupported
	}
	p, err := DecodeDHCPParameter(b.Data)
	if err != nil || p.Code != b.ID.Suboption() {
		return BlockErrorSetNotPossible
	}
	p.Data = append([]byte(nil), p.Data...)
	return r.call(func() BlockError { return ds.SetDHCP(p, permanent) })
}

// validSuite checks an IP suite of a Set: a unicast address, a contiguous
// mask, an address that is not the subnet's network or broadcast address,
// and a gateway that is unset, equal to the address (PROFINET's way of
// saying "no gateway") or in the subnet.
func validSuite(s IPSuite) bool {
	if !s.Addr.Is4() || !s.Mask.Is4() {
		return false
	}
	a4 := s.Addr.As4()
	if a4[0] == 0 || a4[0] == 127 || a4[0] >= 224 {
		return false
	}
	addr := binary.BigEndian.Uint32(a4[:])
	m4 := s.Mask.As4()
	m := binary.BigEndian.Uint32(m4[:])
	if inv := ^m; m == 0 || inv&(inv+1) != 0 {
		return false
	}
	if host := addr &^ m; m < 0xFFFFFFFE && (host == 0 || host == ^m) {
		return false
	}
	if s.Gateway.Is4() && !s.Gateway.IsUnspecified() && s.Gateway != s.Addr {
		g4 := s.Gateway.As4()
		if binary.BigEndian.Uint32(g4[:])&m != addr&m {
			return false
		}
	}
	return true
}

func (r *Responder) reply(ctx context.Context, dst ethernet.MAC, f *Frame) {
	r.send(ctx, dst, f, f.Service.String()+" response")
}

func (r *Responder) send(ctx context.Context, dst ethernet.MAC, f *Frame, what string) {
	hdr := ethernet.Frame{Dst: dst, Src: r.mux.HardwareAddr(), EtherType: ethernet.EtherTypeProfinet}
	b := hdr.AppendHeader(make([]byte, 0, 256))
	b, err := f.AppendTo(b)
	if err != nil {
		r.log.Errorf("dcp: encode %s: %v", what, err)
		return
	}
	if err := r.mux.Send(ctx, ethernet.Pad(b, 0)); err != nil && ctx.Err() == nil {
		r.log.Warnf("dcp: send %s to %s: %v", what, dst, err)
	}
}

func init() {
	hook.DCPLiveIdentity = func(responder, identity any) {
		f := identity.(func() Identity)
		responder.(*Responder).live.Store(&f)
	}
}
