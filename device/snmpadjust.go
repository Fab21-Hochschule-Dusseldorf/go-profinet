// SPDX-License-Identifier: MIT

package device

import (
	"fmt"

	"github.com/otfabric/go-profinet/pnio"
)

// The SNMP records of PROFINET Security Class 1 (SNMPConfig.Adjustable):
// CIMSNMPAdjust (0x8200) changes the agent's access, CIMSNMPReal (0x8201)
// reports it, both on the interface submodule. Their layout is in
// pnio/cim.go; what the device does with them follows p-net 67301c5fc7
// (src/device/pf_cim.c, src/common/pf_snmp.c, src/device/pf_cmrdr.c),
// the only implementation found; PI's Security Class 1 guideline was not
// read:
//
//   - a write is validated as pnio.CIMSNMPAdjust.Validate says, stored
//     (Config.Store) and applied; an empty name keeps the current one
//     (p-net: "Zero length is allowed (means keep existing name)"), an
//     interoperability interpretation pending PI's normative text, for
//     these two community names only;
//   - a read of CIMSNMPAdjust returns the SNMPControl with both names
//     empty ("community name lengths shall be 0 in read requests"), and
//     no data before the first write;
//   - a read of CIMSNMPReal returns the SNMPControl in force;
//   - ResetToFactory of the communication parameters returns to the
//     configuration.

// storedSNMP is the access a controller set with CIMSNMPAdjust. The names
// are kept while SNMP is disabled, for a later write that keeps them.
type storedSNMP struct {
	Control   pnio.SNMPControl `json:"control"`
	ReadOnly  string           `json:"readOnly"`
	ReadWrite string           `json:"readWrite,omitempty"`
}

// validate checks a stored access: a known SNMPControl and a read-only
// community, which every access the device stores has.
func (s *storedSNMP) validate() error {
	if s.Control > pnio.SNMPReadWrite || s.ReadOnly == "" {
		return fmt.Errorf("SNMP access %s with read-only community %q", s.Control, s.ReadOnly)
	}
	return nil
}

// snmpAccessLocked returns the SNMP access in force and the communities
// the agent accepts for it. d.mu is held.
func (d *Device) snmpAccessLocked() (pnio.SNMPControl, []string) {
	s := d.snmpAdj
	if s == nil {
		return pnio.SNMPReadOnly, []string{d.cfg.SNMP.Community}
	}
	switch s.Control {
	case pnio.SNMPDisabled:
		return s.Control, nil
	case pnio.SNMPReadOnly:
		return s.Control, []string{s.ReadOnly}
	default:
		c := []string{s.ReadOnly}
		if s.ReadWrite != "" {
			c = append(c, s.ReadWrite)
		}
		return s.Control, c
	}
}

// applySNMPLocked gives the agent the communities of the access in
// force. d.mu is held.
func (d *Device) applySNMPLocked() {
	if d.snmpA == nil {
		return
	}
	_, c := d.snmpAccessLocked()
	// The communities are validated (never empty).
	_ = d.snmpA.SetCommunities(c...)
}

// snmpAdjustable reports whether the device serves the CIM SNMP records.
func (d *Device) snmpAdjustable() bool { return d.cfg.SNMP != nil && d.cfg.SNMP.Adjustable }

// readSNMPRecord serves a read of CIMSNMPAdjust or CIMSNMPReal.
func (d *Device) readSNMPRecord(q pnio.ReadReq) (b []byte, handled bool, err error) {
	if !d.snmpAdjustable() || (q.Index != pnio.IndexCIMSNMPAdjust && q.Index != pnio.IndexCIMSNMPReal) {
		return nil, false, nil
	}
	if !isInterface(q.Slot, q.Subslot) {
		return nil, true, errInvalidIndex
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	control, _ := d.snmpAccessLocked()
	if q.Index == pnio.IndexCIMSNMPReal {
		return (&pnio.CIMSNMPReal{Control: control}).Append(nil), true, nil
	}
	if d.snmpAdj == nil {
		// Nothing written: no data, as p-net answers.
		return []byte{}, true, nil
	}
	return (&pnio.CIMSNMPAdjust{Control: control}).Append(nil), true, nil
}

// writeSNMPRecord serves a write of CIMSNMPAdjust (CIMSNMPReal is read
// only).
func (d *Device) writeSNMPRecord(q pnio.WriteReq, data []byte) (handled bool, err error) {
	if !d.snmpAdjustable() || (q.Index != pnio.IndexCIMSNMPAdjust && q.Index != pnio.IndexCIMSNMPReal) {
		return false, nil
	}
	if !isInterface(q.Slot, q.Subslot) {
		return true, errInvalidIndex
	}
	if q.Index == pnio.IndexCIMSNMPReal {
		return true, rwErr(pnio.RWAccessDenied)
	}
	blk, err := oneBlock(data)
	if err != nil {
		return true, err
	}
	c, err := pnio.DecodeCIMSNMPAdjust(blk)
	if err != nil || c.Validate() != nil {
		return true, rwErr(pnio.RWInvalidParameter)
	}
	// Writes and the reset are serialized by storeMu: each computes the
	// new access from the one in force, saves it, then applies it.
	d.storeMu.Lock()
	defer d.storeMu.Unlock()
	d.mu.Lock()
	next := storedSNMP{ReadOnly: d.cfg.SNMP.Community}
	if d.snmpAdj != nil {
		next = *d.snmpAdj
	}
	d.mu.Unlock()
	next.Control = c.Control
	if c.ReadOnlyCommunity != "" {
		next.ReadOnly = c.ReadOnlyCommunity
	}
	if c.ReadWriteCommunity != "" {
		next.ReadWrite = c.ReadWriteCommunity
	}
	if d.cfg.Store != nil {
		if err := d.saveLocked(func(p *persisted) { s := next; p.SNMP = &s }); err != nil {
			return true, rwErr(pnio.RWWriteError)
		}
	}
	d.mu.Lock()
	d.snmpAdj = &next
	d.applySNMPLocked()
	d.mu.Unlock()
	d.log.Infof("device: SNMP access set to %s by CIMSNMPAdjust", next.Control)
	return true, nil
}

// resetSNMP returns the SNMP access to the configuration
// (ResetToFactory of the communication parameters).
func (d *Device) resetSNMP() error {
	d.storeMu.Lock()
	defer d.storeMu.Unlock()
	if d.cfg.Store != nil {
		if err := d.saveLocked(func(p *persisted) { p.SNMP = nil }); err != nil {
			return err
		}
	}
	d.mu.Lock()
	d.snmpAdj = nil
	d.applySNMPLocked()
	d.mu.Unlock()
	return nil
}
