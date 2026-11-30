// SPDX-License-Identifier: MIT

package dcp

import (
	"context"
	"fmt"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/ethernet"
	"github.com/otfabric/go-profinet/internal/guard"
	"github.com/otfabric/go-profinet/internal/logx"
)

// SetAllowlist restricts the Set blocks a [Client] sends
// (ClientOptions.Allowed): a local measure of the application, checked
// before anything is sent. A Set request with a block outside Blocks is
// refused as a whole with a *NotAllowedError (profinet.ErrNotAllowed);
// the device sees nothing.
//
// It covers every Set of the client: Set, SetName, SetIP, SetDHCP, Signal
// and ResetToFactory. The transaction brackets Control/Start and
// Control/Stop, which change nothing, are not checked. Identify and Get,
// which read, are not covered: DCP answers them to whoever asks.
//
// A nil *SetAllowlist (the default) restricts nothing. A SetAllowlist
// with no Blocks allows no Set.
type SetAllowlist struct {
	// Blocks are the blocks (option and suboption) a Set may carry, for
	// example DeviceName and IPParameter. A DHCP option is the block of
	// its code (DHCPParameter.BlockID).
	Blocks []BlockID
	// Refused receives a fact for each Set request the allow-list
	// refused, on the goroutine of the call, before the call returns. It
	// must not block. One that panics or ends its goroutine
	// (runtime.Goexit) is logged, and the refusal stands.
	Refused func(SetRefusal)
}

// SetRefusal is the fact of a Set request a [SetAllowlist] refused. The
// stage is "refused before sending": nothing reached the device.
type SetRefusal struct {
	Time time.Time
	// Dst is the device's MAC address the request was for.
	Dst ethernet.MAC
	// Block is the first block of the request the allow-list refused,
	// Qualifier its BlockQualifier.
	Block     BlockID
	Qualifier uint16
	// Err is the *NotAllowedError the call returns.
	Err error
}

// NotAllowedError is the error of a Set request a [SetAllowlist] refused:
// Block is the first block it does not allow. It matches
// profinet.ErrNotAllowed.
type NotAllowedError struct {
	Block BlockID
}

func (e *NotAllowedError) Error() string {
	return fmt.Sprintf("dcp: set %s: %v", e.Block, profinet.ErrNotAllowed)
}

// Unwrap returns profinet.ErrNotAllowed.
func (e *NotAllowedError) Unwrap() error { return profinet.ErrNotAllowed }

// setAllow is a SetAllowlist as the client keeps it: a copy taken by
// NewClient, which later changes to the application's value do not reach.
type setAllow struct {
	blocks  map[BlockID]bool
	refused func(SetRefusal)
}

func newSetAllow(a *SetAllowlist) *setAllow {
	if a == nil {
		return nil
	}
	s := &setAllow{blocks: make(map[BlockID]bool, len(a.Blocks)), refused: a.Refused}
	for _, b := range a.Blocks {
		s.blocks[b] = true
	}
	return s
}

// allows reports whether a Set may carry block b.
func (s *setAllow) allows(b BlockID) bool {
	return s == nil || b == CtrlStart || b == CtrlStop || s.blocks[b]
}

// Allows reports whether the client's allow-list (ClientOptions.Allowed)
// lets a Set carry block b. It is true for every block without one, and
// for the transaction brackets Control/Start and Control/Stop.
func (c *Client) Allows(b BlockID) bool { return c.allow.allows(b) }

// permitted checks the blocks of a Set to dst against the allow-list. A
// refusal is logged and reported as a SetRefusal, and returned.
func (c *Client) permitted(ctx context.Context, dst ethernet.MAC, blocks []SetBlock) error {
	if c.allow == nil {
		return nil
	}
	for _, b := range blocks {
		if c.allow.allows(b.ID) {
			continue
		}
		err := &NotAllowedError{Block: b.ID}
		logx.Log(ctx, c.log, logx.Warn, "dcp: set not allowed", "dst", dst, "block", b.ID)
		if f := c.allow.refused; f != nil {
			r := SetRefusal{Time: time.Now(), Dst: dst, Block: b.ID, Qualifier: b.Qualifier, Err: err}
			if gerr := guard.Call(func() { f(r) }); gerr != nil {
				logx.Log(ctx, c.log, logx.Warn, "dcp: SetAllowlist.Refused failed", "error", gerr)
			}
		}
		return err
	}
	return nil
}
