// SPDX-License-Identifier: MIT

package device

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/dcp"
	"github.com/otfabric/go-profinet/internal/guard"
	"github.com/otfabric/go-profinet/pnio"
	"github.com/otfabric/go-profinet/store"
)

// DefaultStoreKey is the key of a device's state in its Config.Store.
const DefaultStoreKey = "device"

// What a device keeps in its store, and when:
//
//   - The station name and the IP suite: a permanent DCP Set saves the
//     new value; a temporary one saves an empty one, so that the device
//     restarts without it (the "CMINA" behaviour of IEC 61158-6-10, as
//     p-net implements it: a temporary Set clears the stored value).
//   - DHCP options: a permanent DCP Set saves the new option; a temporary
//     one leaves the stored options (as p-net).
//   - I&M1 to I&M4: every accepted write.
//   - The SNMP access a controller set with CIMSNMPAdjust
//     (SNMPConfig.Adjustable): every accepted write, the community names
//     included. A device that is not Adjustable ignores it.
//   - ResetToFactory saves what it resets (empty I&M; an empty name and IP
//     suite, the configured DHCP options and no SNMP access).
//
// A device saves before it applies: when the store fails, the DCP Set is
// refused with "resource error" and the I&M write with "application write
// error", and nothing changes. One change is saved at a time, outside the
// device's locks and bounded by Config.StoreTimeout; a change that comes
// meanwhile is refused at once ("resource error", "resource busy"). A
// failed save leaves the store uncertain until the device has read it
// back (StoreStats). Values a controller writes at every start
// (port, interface and MRP adjustments, user records) are not kept.
//
// At start a stored value takes the place of its Config value (Config is
// the factory state). A store that cannot be read or holds a value that
// does not decode is logged, reported by Device.StoreError, and the device
// starts from Config.

// persisted is the stored state, JSON, version 1. A nil field was never
// saved.
type persisted struct {
	Version int                 `json:"version"`
	Name    *string             `json:"name,omitempty"`
	IP      *storedIP           `json:"ip,omitempty"`
	DHCP    []dcp.DHCPParameter `json:"dhcp,omitempty"`
	IM      *storedIM           `json:"im,omitempty"`
	SNMP    *storedSNMP         `json:"snmp,omitempty"`
}

const persistVersion = 1

type storedIP struct {
	Addr    string `json:"addr"`
	Mask    string `json:"mask"`
	Gateway string `json:"gateway"`
}

type storedIM struct {
	IM1 pnio.IM1 `json:"im1"`
	IM2 pnio.IM2 `json:"im2"`
	IM3 pnio.IM3 `json:"im3"`
	IM4 []byte   `json:"im4"`
}

func toStoredIP(s dcp.IPSuite) *storedIP {
	str := func(a netip.Addr) string {
		if !a.IsValid() {
			return ""
		}
		return a.String()
	}
	return &storedIP{Addr: str(s.Addr), Mask: str(s.Mask), Gateway: str(s.Gateway)}
}

func (s *storedIP) suite() (dcp.IPSuite, error) {
	parse := func(v string) (netip.Addr, error) {
		if v == "" {
			return netip.Addr{}, nil
		}
		a, err := netip.ParseAddr(v)
		if err == nil && !a.Is4() {
			err = fmt.Errorf("%s is not IPv4", v)
		}
		return a, err
	}
	var out dcp.IPSuite
	var err error
	if out.Addr, err = parse(s.Addr); err != nil {
		return out, err
	}
	if out.Mask, err = parse(s.Mask); err != nil {
		return out, err
	}
	out.Gateway, err = parse(s.Gateway)
	return out, err
}

func toStoredIM(m IMData) *storedIM {
	return &storedIM{IM1: m.IM1, IM2: m.IM2, IM3: m.IM3, IM4: append([]byte(nil), m.IM4.Signature[:]...)}
}

func (s *storedIM) data() (IMData, error) {
	if len(s.IM4) != pnio.IMSignatureLen {
		return IMData{}, fmt.Errorf("I&M4 of %d octets", len(s.IM4))
	}
	m := IMData{IM1: s.IM1, IM2: s.IM2, IM3: s.IM3}
	copy(m.IM4.Signature[:], s.IM4)
	return m, nil
}

// loadState reads the stored state and applies it to the device being
// built (no lock needed). Failures are logged and kept in storeErr.
func (d *Device) loadState() {
	b, err := d.cfg.Store.Load(d.ctx, d.storeKey)
	if errors.Is(err, store.ErrNotFound) {
		return
	}
	var p persisted
	if err == nil {
		if err = json.Unmarshal(b, &p); err == nil && p.Version != persistVersion {
			err = fmt.Errorf("version %d", p.Version)
		}
	}
	var ip dcp.IPSuite
	var im IMData
	if err == nil && p.IP != nil {
		ip, err = p.IP.suite()
	}
	if err == nil && p.IM != nil {
		im, err = p.IM.data()
	}
	if err == nil && p.Name != nil && *p.Name != "" {
		err = dcp.ValidateStationName(*p.Name)
	}
	if err == nil && p.SNMP != nil {
		err = p.SNMP.validate()
	}
	if err != nil {
		d.storeErr = fmt.Errorf("device: stored state %q: %w", d.storeKey, err)
		d.log.Warnf("%v; starting from the configuration", d.storeErr)
		return
	}
	d.stored = p
	d.savedRaw = b
	if p.Name != nil {
		d.name = *p.Name
	}
	if p.IP != nil {
		d.ip, d.ipDHCP = ip, false
	}
	for _, o := range p.DHCP {
		d.dhcp = setDHCP(d.dhcp, o)
	}
	if p.IM != nil {
		d.im = im
	}
	if p.SNMP != nil && d.snmpAdjustable() {
		s := *p.SNMP
		d.snmpAdj = &s
	}
}

// errStoreBusy refuses a change while another is being saved, or while
// a save whose outcome is unknown still runs.
var errStoreBusy = errors.New("device: store busy")

// defaultStoreTimeout bounds each call of Config.Store (StoreTimeout).
const defaultStoreTimeout = 5 * time.Second

// StoreStats are the counters of a device's Config.Store.
type StoreStats struct {
	// Saved counts the saves that succeeded, Failed those that failed,
	// timed out, panicked or ended their goroutine.
	Saved, Failed uint64
	// Busy counts the changes refused at once because another change was
	// being saved, or a save whose outcome is unknown still ran.
	Busy uint64
	// Reconciled counts the times the device read the store back after
	// a failed save and brought it to the state it runs with.
	Reconciled uint64
	// Uncertain is set while the outcome of a failed save is unknown:
	// the store may hold the refused change. The next change first reads
	// the store back, once no save runs any more, and restores the state
	// the device runs with; until that succeeds, changes are refused.
	Uncertain bool
}

// persist applies change to a copy of the stored state and saves it; the
// stored state changes only when the save succeeded. Without a store it
// does nothing. It must not be called with d.mu held.
func (d *Device) persist(change func(p *persisted)) error {
	if d.cfg.Store == nil {
		return nil
	}
	return d.persistApply(change, nil)
}

// persistApply saves the stored state with change applied and, once the
// save succeeded, runs apply (nil: nothing), which makes the change take
// effect in memory. change and apply run under storeMu, so that the
// changes that compute from what the device runs with are serialized;
// the save runs without it. One change is saved at a time: another that
// comes meanwhile fails at once with errStoreBusy (staging reservation).
// The save is bounded by StoreTimeout; a save that fails, times out,
// panics or ends its goroutine leaves the store uncertain (it may hold
// the change), and the device then refuses changes until it has read
// the store back, once no save runs any more, and restored the state it
// runs with (reconcile). The device publishes only what was saved.
// Without a store, change and apply run as they would with one.
func (d *Device) persistApply(change func(p *persisted), apply func()) error {
	d.storeMu.Lock()
	if d.cfg.Store == nil {
		defer d.storeMu.Unlock()
		var p persisted
		change(&p)
		if apply != nil {
			apply()
		}
		return nil
	}
	if err := d.reserveLocked(); err != nil {
		d.storeMu.Unlock()
		return err
	}
	p := d.stored
	p.Version = persistVersion
	p.DHCP = cloneDHCP(p.DHCP)
	change(&p)
	b, err := json.Marshal(p)
	if err != nil || bytes.Equal(b, d.savedRaw) {
		// An unchanged state is not saved again: a repeated request (a
		// DCP Set retransmitted) keeps the previous version a store
		// holds for recovery.
		if err == nil && apply != nil {
			apply()
		}
		d.storeSaving = false
		d.storeMu.Unlock()
		return err
	}
	d.storeMu.Unlock()
	err = d.storeCall(func(ctx context.Context) error { return d.cfg.Store.Save(ctx, d.storeKey, b) })
	d.storeMu.Lock()
	defer d.storeMu.Unlock()
	d.storeSaving = false
	if err != nil {
		d.storeStats.Failed++
		d.storeFenced = true
		d.log.Warnf("device: save state %q: %v", d.storeKey, err)
		return fmt.Errorf("device: save state: %w", err)
	}
	d.storeStats.Saved++
	d.stored = p
	d.savedRaw = b
	if apply != nil {
		apply()
	}
	return nil
}

// reserveLocked takes the store for one change, reconciling it first
// when a failed save left it uncertain. Called with storeMu held, which
// it releases while it reconciles.
func (d *Device) reserveLocked() error {
	if d.storeSaving || d.storeFenced && d.storeRunning > 0 {
		d.storeStats.Busy++
		return errStoreBusy
	}
	d.storeSaving = true
	if !d.storeFenced {
		return nil
	}
	d.storeMu.Unlock()
	err := d.reconcile()
	d.storeMu.Lock()
	if err != nil {
		d.storeSaving = false
		d.log.Warnf("device: reconcile stored state %q: %v", d.storeKey, err)
		return fmt.Errorf("device: reconcile stored state: %w", err)
	}
	d.storeFenced = false
	d.storeStats.Reconciled++
	return nil
}

// reconcile reads the store back after a failed save and, when it does
// not hold the state the device runs with (savedRaw; nothing when the
// device never saved or loaded one), restores that state. The caller
// holds the reservation; no save runs.
func (d *Device) reconcile() error {
	d.storeMu.Lock()
	want := d.savedRaw
	d.storeMu.Unlock()
	var got []byte
	err := d.storeCall(func(ctx context.Context) error {
		var err error
		got, err = d.cfg.Store.Load(ctx, d.storeKey)
		return err
	})
	switch {
	case errors.Is(err, store.ErrNotFound):
		if want == nil {
			return nil
		}
	case err != nil:
		return err
	case bytes.Equal(got, want):
		return nil
	}
	if want == nil {
		return d.storeCall(func(ctx context.Context) error { return d.cfg.Store.Delete(ctx, d.storeKey) })
	}
	return d.storeCall(func(ctx context.Context) error { return d.cfg.Store.Save(ctx, d.storeKey, want) })
}

// storeCall runs one call of the store as a callback, bounded by
// StoreTimeout and by Close: one that panics or ends its goroutine
// fails, and the device stops waiting for one that blocks (it is
// abandoned, counted in storeRunning until it returns).
func (d *Device) storeCall(f func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(d.ctx, d.cfg.StoreTimeout)
	defer cancel()
	d.storeMu.Lock()
	d.storeRunning++
	d.storeMu.Unlock()
	started := false
	err, gerr := guard.Do(d.exec, ctx.Done(), func() error {
		started = true
		defer func() {
			d.storeMu.Lock()
			d.storeRunning--
			d.storeMu.Unlock()
		}()
		return f(ctx)
	})
	if errors.Is(gerr, guard.ErrStopped) && !started {
		d.storeMu.Lock()
		d.storeRunning--
		d.storeMu.Unlock()
	}
	if gerr != nil {
		return gerr
	}
	return err
}

// writeIM changes the I&M records, saving them first: a failed save is
// an application write error and changes nothing; a write that comes
// while another change is being saved is refused with "resource busy".
func (d *Device) writeIM(set func(m *IMData)) error {
	var im IMData
	err := d.persistApply(func(p *persisted) {
		d.mu.Lock()
		im = d.im
		d.mu.Unlock()
		set(&im)
		if d.cfg.Store != nil {
			p.IM = toStoredIM(im)
		}
	}, func() {
		d.mu.Lock()
		d.im = im
		d.mu.Unlock()
	})
	return storeRWErr(err)
}

// storeRWErr is the record error of a failed save: "resource busy" for a
// change refused because another is being saved, "application write
// error" otherwise.
func storeRWErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errStoreBusy):
		return rwErr(pnio.RWResourceBusy)
	default:
		return rwErr(pnio.RWWriteError)
	}
}

// StoreError returns why the stored state could not be used at start, or
// nil.
func (d *Device) StoreError() error { return d.storeErr }

// setDHCP replaces or appends a DHCP option.
func setDHCP(opts []dcp.DHCPParameter, p dcp.DHCPParameter) []dcp.DHCPParameter {
	p = dcp.DHCPParameter{Code: p.Code, Data: append([]byte(nil), p.Data...)}
	for i := range opts {
		if opts[i].Code == p.Code {
			opts[i] = p
			return opts
		}
	}
	return append(opts, p)
}

func checkStoreKey(k string) error {
	if err := store.ValidKey(k); err != nil {
		return fmt.Errorf("device: %w: StoreKey %q", profinet.ErrInvalidConfig, k)
	}
	return nil
}
