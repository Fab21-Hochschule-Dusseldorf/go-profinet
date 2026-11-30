// SPDX-License-Identifier: MIT

package controller

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"sync/atomic"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/pnio"
	"github.com/otfabric/go-profinet/rpc"
)

// order is the data representation of the calls the controller makes; it
// matches the drep the RPC client sends (little endian).
var order rpc.ByteOrder = binary.LittleEndian

// RecordClient performs the acyclic PNIO services of one device: Read,
// Write, ReadImplicit, Control and Release. It is safe for concurrent use.
//
// With an allow-list (NewRecordClientWith, or the controller's
// Config.Allowed) every call is checked against it before anything is
// sent; a refused one returns a *NotAllowedError.
type RecordClient struct {
	rpc    *rpc.Client
	act    *rpc.Activity
	addr   net.Addr
	object rpc.UUID
	seq    atomic.Uint32
	// allow restricts what the client sends; nil allows everything.
	allow *allow
	// station names the controller's device in a Refusal; empty for a
	// client of the application's.
	station string
}

// next16 advances a 16-bit sequence counter (a PNIO sequence number or
// session key) kept in c; the counter wraps modulo 2^16 by definition.
func next16(c *atomic.Uint32) uint16 {
	return uint16(c.Add(1) & math.MaxUint16)
}

// maxRecordData is the largest RecordDataLength of a write request: the
// 32-bit field's range. Tests lower it to reach the refusal without
// gigabytes of data; it is never above math.MaxUint32.
var maxRecordData int64 = math.MaxUint32

// recordLength returns n as the 32-bit RecordDataLength of a write
// request, or an error when n does not fit.
func recordLength(n int) (uint32, error) {
	if n < 0 || int64(n) > maxRecordData {
		return 0, fmt.Errorf("%w: record data length %d does not fit 32 bits", profinet.ErrInvalidConfig, n)
	}
	return uint32(int64(n) & math.MaxUint32), nil
}

// NewRecordClient returns a client for the device at addr (its RPC
// endpoint, port 34964) with PNIO object UUID object (see
// pnio.ObjectUUID). Its calls share one RPC activity, as the calls of one
// AR must; they run one at a time.
func NewRecordClient(c *rpc.Client, addr net.Addr, object rpc.UUID) *RecordClient {
	return &RecordClient{rpc: c, act: c.NewActivity(), addr: addr, object: object}
}

// Addr returns the device's RPC address.
func (r *RecordClient) Addr() net.Addr { return r.addr }

// call performs one PNIO call and returns the status and blocks of the
// response.
func (r *RecordClient) call(ctx context.Context, op pnio.OpNum, blocks []byte) (pnio.Status, []byte, error) {
	body := pnio.AppendNDRRequest(nil, order, pnio.DefaultArgsMaximum, blocks)
	// Calls are marked idempotent, as PROFINET controllers send them: the
	// device's response cache answers a retransmission, and no CL ACK
	// follows the response (p-net and pnio-rs do not process ACKs).
	resp, err := r.rpc.DoActivity(ctx, r.act, r.addr, rpc.Call{Object: r.object, Iface: pnio.DeviceInterface, IfaceVersion: pnio.InterfaceVersion, OpNum: uint16(op), Idempotent: true, Body: body})
	if err != nil {
		return pnio.Status{}, nil, err
	}
	return pnio.DecodeNDRResponse(resp.Body, resp.Header.Order())
}

// Record addresses one record.
type Record struct {
	API     uint32
	Slot    uint16
	Subslot uint16
	Index   pnio.Index
}

func (rec Record) String() string {
	return fmt.Sprintf("%d/%d/0x%04X index %s", rec.API, rec.Slot, rec.Subslot, rec.Index)
}

// Read reads a record within an AR (ar is the AR UUID) or, with a nil ar,
// implicitly (ReadImplicit, no AR needed). maxLen bounds the data; zero
// means 4096. A PNIO error is returned as a *pnio.StatusError.
func (r *RecordClient) Read(ctx context.Context, ar rpc.UUID, rec Record, maxLen uint32) ([]byte, error) {
	if maxLen == 0 {
		maxLen = 4096
	}
	op, class := pnio.OpRead, OpRead
	if ar.IsNil() {
		op, class = pnio.OpReadImplicit, OpReadImplicit
	}
	if err := r.permitted(ctx, class, ar, rec); err != nil {
		return nil, err
	}
	q := pnio.ReadReq{Seq: next16(&r.seq), ARUUID: ar, API: rec.API, Slot: rec.Slot, Subslot: rec.Subslot, Index: rec.Index, Length: maxLen}
	st, blocks, err := r.call(ctx, op, q.Append(nil))
	if err != nil {
		return nil, fmt.Errorf("controller: read %s: %w", rec, err)
	}
	if !st.OK() {
		return nil, &pnio.StatusError{Op: "read " + rec.String(), Status: st}
	}
	blk, rest, err := pnio.ReadBlock(blocks)
	if err != nil {
		return nil, fmt.Errorf("controller: read %s: %w", rec, err)
	}
	h, err := pnio.DecodeReadRes(blk)
	if err != nil {
		return nil, fmt.Errorf("controller: read %s: %w", rec, err)
	}
	if uint64(h.Length) > uint64(len(rest)) {
		return nil, fmt.Errorf("controller: read %s: %w: RecordDataLength %d, %d octets present", rec, profinet.ErrMalformed, h.Length, len(rest))
	}
	if h.Length > maxLen {
		return nil, fmt.Errorf("controller: read %s: %w: RecordDataLength %d exceeds the requested %d", rec, profinet.ErrMalformed, h.Length, maxLen)
	}
	return append([]byte(nil), rest[:h.Length]...), nil
}

// Write writes a record within an AR.
func (r *RecordClient) Write(ctx context.Context, ar rpc.UUID, rec Record, data []byte) error {
	n, err := recordLength(len(data))
	if err != nil {
		return fmt.Errorf("controller: write %s: %w", rec, err)
	}
	if err := r.permitted(ctx, OpWrite, ar, rec); err != nil {
		return err
	}
	q := pnio.WriteReq{Seq: next16(&r.seq), ARUUID: ar, API: rec.API, Slot: rec.Slot, Subslot: rec.Subslot, Index: rec.Index, Length: n}
	st, blocks, err := r.call(ctx, pnio.OpWrite, append(q.Append(nil), data...))
	if err != nil {
		return fmt.Errorf("controller: write %s: %w", rec, err)
	}
	if blk, _, err := pnio.ReadBlock(blocks); err == nil {
		if res, err := pnio.DecodeWriteRes(blk); err == nil && !res.Status.OK() {
			st = res.Status
		}
	}
	if !st.OK() {
		return &pnio.StatusError{Op: "write " + rec.String(), Status: st}
	}
	return nil
}

// WriteItem is one record of a WriteMultiple.
type WriteItem struct {
	Record Record
	Data   []byte
}

// WriteMultiple writes several records in one call (index 0xE040). It
// returns the status of each item; err reports a transport failure or a
// failed call without per-item results. With an allow-list, each item is
// checked as one OpWrite, and one item it refuses refuses the call.
func (r *RecordClient) WriteMultiple(ctx context.Context, ar rpc.UUID, items []WriteItem) ([]pnio.Status, error) {
	carrier := Record{API: 0xFFFFFFFF, Slot: 0xFFFF, Subslot: 0xFFFF, Index: pnio.IndexWriteMultiple}
	if len(items) == 0 && r.allow != nil && !r.allow.ops[OpWrite] {
		return nil, r.permitted(ctx, OpWrite, ar, carrier)
	}
	for _, it := range items {
		if err := r.permitted(ctx, OpWrite, ar, it.Record); err != nil {
			return nil, err
		}
	}
	mi := make([]pnio.WriteMultipleItem, len(items))
	for i, it := range items {
		// Each item's RecordDataLength fits 32 bits, so the encoder
		// cannot panic; the total is checked below.
		if _, err := recordLength(len(it.Data)); err != nil {
			return nil, fmt.Errorf("controller: write multiple: item %d: %w", i, err)
		}
		mi[i] = pnio.WriteMultipleItem{
			Header: pnio.WriteReq{Seq: next16(&r.seq), ARUUID: ar, API: it.Record.API, Slot: it.Record.Slot, Subslot: it.Record.Subslot, Index: it.Record.Index},
			Data:   it.Data,
		}
	}
	data := pnio.AppendWriteMultiple(nil, mi)
	n, err := recordLength(len(data))
	if err != nil {
		return nil, fmt.Errorf("controller: write multiple: %w", err)
	}
	q := pnio.WriteReq{Seq: next16(&r.seq), ARUUID: ar, API: carrier.API, Slot: carrier.Slot, Subslot: carrier.Subslot, Index: carrier.Index, Length: n}
	st, blocks, err := r.call(ctx, pnio.OpWrite, append(q.Append(nil), data...))
	if err != nil {
		return nil, fmt.Errorf("controller: write multiple: %w", err)
	}
	raws, err := pnio.SplitBlocks(blocks)
	if err != nil || len(raws) == 0 {
		if !st.OK() {
			return nil, &pnio.StatusError{Op: "write multiple", Status: st}
		}
		return nil, fmt.Errorf("controller: write multiple: %w: no results", profinet.ErrMalformed)
	}
	out := make([]pnio.Status, 0, len(raws))
	for i, b := range raws {
		res, err := pnio.DecodeWriteRes(b)
		if err != nil {
			return out, err
		}
		// The first header is that of the WriteMultiple itself (p-net
		// sends it; Wireshark expects it); the items follow.
		if i == 0 && len(raws) > 1 && res.Index == pnio.IndexWriteMultiple {
			continue
		}
		out = append(out, res.Status)
	}
	if len(out) > len(items) {
		return nil, fmt.Errorf("controller: write multiple: %w: %d results for %d items", profinet.ErrMalformed, len(out), len(items))
	}
	return out, nil
}

// Control sends a control block (PrmEnd, PrmBegin) and checks the Done
// acknowledgement. An allow-list never restricts a Release.
func (r *RecordClient) Control(ctx context.Context, c pnio.ControlBlock) error {
	if class, restricted := controlOp(c.Type); restricted {
		if err := r.permitted(ctx, class, c.ARUUID, Record{}); err != nil {
			return err
		}
	}
	op := pnio.OpControl
	if c.Type == pnio.BlockReleaseReq {
		op = pnio.OpRelease
	}
	st, blocks, err := r.call(ctx, op, c.Append(nil))
	if err != nil {
		return fmt.Errorf("controller: %s: %w", c.Type, err)
	}
	if !st.OK() {
		return &pnio.StatusError{Op: c.Type.String(), Status: st}
	}
	blk, _, err := pnio.ReadBlock(blocks)
	if err != nil {
		return fmt.Errorf("controller: %s: %w", c.Type, err)
	}
	res, err := pnio.DecodeControlBlock(blk)
	if err != nil {
		return fmt.Errorf("controller: %s: %w", c.Type, err)
	}
	if res.Type != c.Type|0x8000 || res.Command&pnio.CmdDone == 0 || res.ARUUID != c.ARUUID {
		return fmt.Errorf("controller: %s: %w: answered by %s with command 0x%04X", c.Type, profinet.ErrMalformed, res.Type, res.Command)
	}
	return nil
}

// Connect sends a Connect request and returns the decoded response.
func (r *RecordClient) Connect(ctx context.Context, req *pnio.ConnectRequest) (*pnio.ConnectResponse, error) {
	if err := r.permitted(ctx, OpConnect, req.AR.ARUUID, Record{}); err != nil {
		return nil, err
	}
	body, err := encodeSafely(func() ([]byte, error) { return req.Append(nil), nil })
	if err != nil {
		return nil, fmt.Errorf("controller: connect: %w", err)
	}
	st, blocks, err := r.call(ctx, pnio.OpConnect, body)
	if err != nil {
		return nil, fmt.Errorf("controller: connect: %w", err)
	}
	if !st.OK() {
		return nil, &pnio.StatusError{Op: "connect", Status: st}
	}
	resp, err := pnio.DecodeConnectResponse(blocks)
	if err != nil {
		return nil, fmt.Errorf("controller: connect: %w", err)
	}
	return &resp, nil
}

// ReadIM0 reads I&M0 of a submodule (the DAP: slot 0, subslot 1).
func (r *RecordClient) ReadIM0(ctx context.Context, ar rpc.UUID, slot, subslot uint16) (pnio.IM0, error) {
	b, err := r.Read(ctx, ar, Record{Slot: slot, Subslot: subslot, Index: pnio.IndexIM0}, 0)
	if err != nil {
		return pnio.IM0{}, err
	}
	blk, _, err := pnio.ReadBlock(b)
	if err != nil {
		return pnio.IM0{}, err
	}
	return pnio.DecodeIM0(blk)
}

// ReadAPIData reads the APIs of the device (APIData, index 0xF821),
// within an AR or, with a nil ar, implicitly. The read header addresses
// API 0, slot 0, subslot 1 (the DAP), as for I&M0. A device that does not
// support the record answers with a PNIO error (*pnio.StatusError).
func (r *RecordClient) ReadAPIData(ctx context.Context, ar rpc.UUID) ([]uint32, error) {
	b, err := r.Read(ctx, ar, Record{Slot: 0, Subslot: 1, Index: pnio.IndexAPIData}, 0)
	if err != nil {
		return nil, err
	}
	blk, _, err := pnio.ReadBlock(b)
	if err != nil {
		return nil, err
	}
	d, err := pnio.DecodeAPIData(blk)
	return d.APIs, err
}

// ReadDiagnosis reads the diagnosis of the device (index 0xF80C), or of
// one submodule of API 0 when slot and subslot are given with sub true
// (0x800C); ReadSubmoduleDiagnosis reads a submodule of any API.
func (r *RecordClient) ReadDiagnosis(ctx context.Context, ar rpc.UUID, slot, subslot uint16, sub bool) ([]pnio.DiagnosisData, error) {
	rec := Record{Index: pnio.IndexDiagDMQSDevice}
	if sub {
		rec = Record{Slot: slot, Subslot: subslot, Index: pnio.IndexDiagDMQSSubslot}
	}
	return r.readDiagnosis(ctx, ar, rec)
}

// ReadSubmoduleDiagnosis reads the diagnosis of the submodule at (api,
// slot, subslot) (index 0x800C).
func (r *RecordClient) ReadSubmoduleDiagnosis(ctx context.Context, ar rpc.UUID, api uint32, slot, subslot uint16) ([]pnio.DiagnosisData, error) {
	return r.readDiagnosis(ctx, ar, Record{API: api, Slot: slot, Subslot: subslot, Index: pnio.IndexDiagDMQSSubslot})
}

func (r *RecordClient) readDiagnosis(ctx context.Context, ar rpc.UUID, rec Record) ([]pnio.DiagnosisData, error) {
	b, err := r.Read(ctx, ar, rec, 0)
	if err != nil {
		return nil, err
	}
	blocks, err := pnio.SplitBlocks(b)
	if err != nil {
		return nil, err
	}
	out := make([]pnio.DiagnosisData, 0, len(blocks))
	for _, blk := range blocks {
		d, err := pnio.DecodeDiagnosisData(blk)
		if err != nil {
			return out, err
		}
		out = append(out, d)
	}
	return out, nil
}

// encodeSafely runs f, which encodes with the pnio and alarm encoders.
// Those panic with an error matching profinet.ErrInvalidConfig when a
// length or count does not fit its field; encodeSafely returns that panic
// as the error. Any other panic is a bug elsewhere and propagates.
func encodeSafely(f func() ([]byte, error)) (b []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(error)
			if !ok || !errors.Is(e, profinet.ErrInvalidConfig) {
				panic(r)
			}
			b, err = nil, e
		}
	}()
	return f()
}
