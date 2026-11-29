// SPDX-License-Identifier: MIT

package device

import (
	"context"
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
type guardedHandler struct {
	h   Handler
	log profinet.Logger
}

func (g guardedHandler) failed(m string, err error) {
	g.log.Warnf("device: Handler.%s: %v", m, err)
}

func (g guardedHandler) ReadRecord(ctx context.Context, r RecordRequest) (b []byte, err error) {
	if gerr := guard.Call(func() { b, err = g.h.ReadRecord(ctx, r) }); gerr != nil {
		g.failed("ReadRecord", gerr)
		return nil, fmt.Errorf("%w (%w)", RecordError(pnio.RWReadError, 0), gerr)
	}
	return b, err
}

func (g guardedHandler) WriteRecord(ctx context.Context, r RecordRequest, data []byte) (err error) {
	if gerr := guard.Call(func() { err = g.h.WriteRecord(ctx, r, data) }); gerr != nil {
		g.failed("WriteRecord", gerr)
		return fmt.Errorf("%w (%w)", RecordError(pnio.RWWriteError, 0), gerr)
	}
	return err
}

func (g guardedHandler) PrmEnd(ctx context.Context, ar ARInfo) (err error) {
	if gerr := guard.Call(func() { err = g.h.PrmEnd(ctx, ar) }); gerr != nil {
		g.failed("PrmEnd", gerr)
		return gerr
	}
	return err
}

func (g guardedHandler) StateChanged(ar ARInfo, from, to ARState) {
	if err := guard.Call(func() { g.h.StateChanged(ar, from, to) }); err != nil {
		g.failed("StateChanged", err)
	}
}

func (g guardedHandler) AlarmAck(ar ARInfo, ack pnio.AlarmAck) {
	if err := guard.Call(func() { g.h.AlarmAck(ar, ack) }); err != nil {
		g.failed("AlarmAck", err)
	}
}

func (g guardedHandler) Signal() {
	if err := guard.Call(g.h.Signal); err != nil {
		g.failed("Signal", err)
	}
}

func (g guardedHandler) ResetToFactory(mode uint16) (code dcp.BlockError) {
	if err := guard.Call(func() { code = g.h.ResetToFactory(mode) }); err != nil {
		g.failed("ResetToFactory", err)
		return dcp.BlockErrorSetNotPossible
	}
	return code
}

func (g guardedHandler) NameChanged(name string, permanent bool) {
	if err := guard.Call(func() { g.h.NameChanged(name, permanent) }); err != nil {
		g.failed("NameChanged", err)
	}
}

func (g guardedHandler) IPChanged(s dcp.IPSuite, permanent bool) {
	if err := guard.Call(func() { g.h.IPChanged(s, permanent) }); err != nil {
		g.failed("IPChanged", err)
	}
}

// guardApplyIP and guardSetDHCP wrap the Config callbacks of a DCP Set: one
// that panics or ends its goroutine refuses the Set.
func guardApplyIP(f func(dcp.IPSuite, bool) error) func(dcp.IPSuite, bool) error {
	if f == nil {
		return nil
	}
	return func(s dcp.IPSuite, permanent bool) (err error) {
		if gerr := guard.Call(func() { err = f(s, permanent) }); gerr != nil {
			return gerr
		}
		return err
	}
}

func guardSetDHCP(f func(dcp.DHCPParameter, bool) dcp.BlockError) func(dcp.DHCPParameter, bool) dcp.BlockError {
	if f == nil {
		return nil
	}
	return func(p dcp.DHCPParameter, permanent bool) (code dcp.BlockError) {
		if err := guard.Call(func() { code = f(p, permanent) }); err != nil {
			return dcp.BlockErrorSetNotPossible
		}
		return code
	}
}
