// SPDX-License-Identifier: MIT

package device

import (
	"context"
	"errors"
	"fmt"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/dcp"
	"github.com/otfabric/go-profinet/internal/guard"
	"github.com/otfabric/go-profinet/pnio"
)

// guardedHandler calls the application's Handler so that a method that
// panics or ends its goroutine (runtime.Goexit) does not end the device
// goroutine that called it: the RPC worker of a request, the reporter of
// an AR's transitions, the alarm goroutine of an AR, the DCP responder. A
// method that decides refuses when it fails that way; one that reports is
// logged. The device wraps only a Handler the application configured.
//
// Each method runs through the device's Exec, which accounts for it: a
// device goroutine stops waiting for it when the device closes (for
// AlarmAck and PrmEnd also when the AR's abort is admitted, for
// ReadRecord and WriteRecord when the request's context ends), and the
// method is then counted as abandoned until it returns. ReadRecord and
// WriteRecord keep their request's reservation (serve.go) until they
// return.
type guardedHandler struct {
	h   Handler
	log profinet.Logger
	x   *guard.Exec
}

// abandoned reports an error of a call the device stopped waiting for, or
// did not start because it is closed.
func abandoned(err error) bool {
	return errors.Is(err, guard.ErrAbandoned) || errors.Is(err, guard.ErrStopped)
}

func (g guardedHandler) failed(m string, err error) {
	if !abandoned(err) {
		g.log.Warnf("device: Handler.%s: %v", m, err)
	}
}

// record is what ReadRecord returns.
type record struct {
	b   []byte
	err error
}

func (g guardedHandler) ReadRecord(ctx context.Context, r RecordRequest) ([]byte, error) {
	res, gerr := guard.DoFor(ctx, g.x, ctx.Done(), func() record {
		b, err := g.h.ReadRecord(ctx, r)
		return record{b, err}
	})
	if gerr != nil {
		g.failed("ReadRecord", gerr)
		return nil, fmt.Errorf("%w (%w)", RecordError(pnio.RWReadError, 0), gerr)
	}
	return res.b, res.err
}

func (g guardedHandler) WriteRecord(ctx context.Context, r RecordRequest, data []byte) error {
	err, gerr := guard.DoFor(ctx, g.x, ctx.Done(), func() error { return g.h.WriteRecord(ctx, r, data) })
	if gerr != nil {
		g.failed("WriteRecord", gerr)
		return fmt.Errorf("%w (%w)", RecordError(pnio.RWWriteError, 0), gerr)
	}
	return err
}

func (g guardedHandler) PrmEnd(ctx context.Context, ar ARInfo) error {
	return g.prmEnd(ctx, nil, ar)
}

// prmEnd is PrmEnd that stops waiting when cancel closes.
func (g guardedHandler) prmEnd(ctx context.Context, cancel <-chan struct{}, ar ARInfo) error {
	err, gerr := guard.Do(g.x, cancel, func() error { return g.h.PrmEnd(ctx, ar) })
	if gerr != nil {
		g.failed("PrmEnd", gerr)
		return gerr
	}
	return err
}

// StateChanged is never called through the guard: the device delivers
// it on the observation goroutine (stateChanged).
func (g guardedHandler) StateChanged(ar ARInfo, from, to ARState) {
	g.h.StateChanged(ar, from, to)
}

// stateChanged queues a transition for the application's Handler on the
// observation goroutine, in the order of the transitions; one that does
// not fit is dropped and counted in Stats().Callbacks.Observations.
func (d *Device) stateChanged(ev stateEvent) {
	g, ok := d.handler.(guardedHandler)
	if !ok {
		return // NopHandler: nothing to report
	}
	d.obs.Post(func() { g.h.StateChanged(ev.info, ev.from, ev.to) })
}

func (g guardedHandler) AlarmAck(ar ARInfo, ack pnio.AlarmAck) {
	g.alarmAck(nil, ar, ack)
}

// alarmAck is AlarmAck that stops waiting when cancel closes.
func (g guardedHandler) alarmAck(cancel <-chan struct{}, ar ARInfo, ack pnio.AlarmAck) {
	if err := g.x.Call(cancel, func() { g.h.AlarmAck(ar, ack) }); err != nil {
		g.failed("AlarmAck", err)
	}
}

func (g guardedHandler) Signal() {
	if err := g.x.Call(nil, g.h.Signal); err != nil {
		g.failed("Signal", err)
	}
}

func (g guardedHandler) ResetToFactory(mode uint16) dcp.BlockError {
	code, err := guard.Do(g.x, nil, func() dcp.BlockError { return g.h.ResetToFactory(mode) })
	if err != nil {
		g.failed("ResetToFactory", err)
		return dcp.BlockErrorSetNotPossible
	}
	return code
}

func (g guardedHandler) NameChanged(name string, permanent bool) {
	if err := g.x.Call(nil, func() { g.h.NameChanged(name, permanent) }); err != nil {
		g.failed("NameChanged", err)
	}
}

func (g guardedHandler) IPChanged(s dcp.IPSuite, permanent bool) {
	if err := g.x.Call(nil, func() { g.h.IPChanged(s, permanent) }); err != nil {
		g.failed("IPChanged", err)
	}
}

// prmEndCall asks the handler whether the application is ready for the
// AR a; the AR's abort ends the wait.
func (d *Device) prmEndCall(ctx context.Context, a *ar) error {
	if g, ok := d.handler.(guardedHandler); ok {
		return g.prmEnd(ctx, ctx.Done(), a.info())
	}
	return d.handler.PrmEnd(ctx, a.info())
}

// alarmAckCall reports an AlarmAck of the AR a to the handler; the AR's
// abort ends the wait, so that the alarm goroutine it runs on, which the
// AR's teardown waits for, goes on.
func (d *Device) alarmAckCall(a *ar, ack pnio.AlarmAck) {
	if g, ok := d.handler.(guardedHandler); ok {
		g.alarmAck(a.context().Done(), a.info(), ack)
		return
	}
	d.handler.AlarmAck(a.info(), ack)
}

// guardApplyIP and guardSetDHCP wrap the Config callbacks of a DCP Set: one
// that panics or ends its goroutine refuses the Set.
func guardApplyIP(x *guard.Exec, f func(dcp.IPSuite, bool) error) func(dcp.IPSuite, bool) error {
	if f == nil {
		return nil
	}
	return func(s dcp.IPSuite, permanent bool) error {
		err, gerr := guard.Do(x, nil, func() error { return f(s, permanent) })
		if gerr != nil {
			return gerr
		}
		return err
	}
}

func guardSetDHCP(x *guard.Exec, f func(dcp.DHCPParameter, bool) dcp.BlockError) func(dcp.DHCPParameter, bool) dcp.BlockError {
	if f == nil {
		return nil
	}
	return func(p dcp.DHCPParameter, permanent bool) dcp.BlockError {
		code, err := guard.Do(x, nil, func() dcp.BlockError { return f(p, permanent) })
		if err != nil {
			return dcp.BlockErrorSetNotPossible
		}
		return code
	}
}
