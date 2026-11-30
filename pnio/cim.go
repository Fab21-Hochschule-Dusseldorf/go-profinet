// SPDX-License-Identifier: MIT

package pnio

import (
	"fmt"
	"math"

	"github.com/otfabric/go-profinet"
)

// The SNMP records of the Communication Interface Management (CIM), one
// capability of PROFINET Security Class 1 (implementing them does not
// make a device Security Class 1). IEC 61158-6-10 and PI's Security Class 1
// guideline were not read: the layout is the one Wireshark's PNIO
// dissector decodes (packet-dcerpc-pn-io.c, dissect_CIMSNMPAdjust_block
// and dissect_CIMSNMPReal_block, added "according to 2.43 pnio version"
// in Wireshark commit 12a711401d), and p-net encodes and decodes
// (rt-labs p-net 67301c5fc7, src/device/pf_block_reader.c
// pf_get_cim_snmp_adjust, src/device/pf_block_writer.c
// pf_put_snmp_cim_snmp_adjust and pf_put_snmp_cim_snmp_real). Both agree
// on the block types, the record indexes, the SNMPControl values and the
// fields.
const (
	BlockCIMSNMPAdjust BlockType = 0x0300
	BlockCIMSNMPReal   BlockType = 0x0302

	// IndexCIMSNMPAdjust is the record a controller writes to change the
	// SNMP access of a device; IndexCIMSNMPReal the record that reports
	// it. p-net serves both on the interface submodule of the DAP.
	IndexCIMSNMPAdjust Index = 0x8200
	IndexCIMSNMPReal   Index = 0x8201
)

// SNMPControl is the SNMP access a device grants (CIMSNMPAdjust,
// CIMSNMPReal).
type SNMPControl uint16

// SNMPControl values (Wireshark's pn_io_snmp_control; p-net's
// pnal_snmp_control_mode_t). 3 and above are reserved.
const (
	SNMPDisabled  SNMPControl = 0
	SNMPReadOnly  SNMPControl = 1
	SNMPReadWrite SNMPControl = 2
)

func (c SNMPControl) String() string {
	switch c {
	case SNMPDisabled:
		return "disabled"
	case SNMPReadOnly:
		return "read-only"
	case SNMPReadWrite:
		return "read-write"
	default:
		return fmt.Sprintf("SNMPControl(%d)", uint16(c))
	}
}

// CIMSNMPAdjust is the CIMSNMPAdjust block (record 0x8200): the SNMP
// access a device is to grant and the community names of it.
//
// In a read response p-net sends both names empty: a device does not
// disclose its community names.
type CIMSNMPAdjust struct {
	Control SNMPControl
	// ReadOnlyCommunity and ReadWriteCommunity are the community names,
	// each at most 255 octets on the wire.
	ReadOnlyCommunity, ReadWriteCommunity string
}

// MaxCommunityLen is the longest community name CIMSNMPAdjust.Validate
// accepts (p-net's pf_snmp_validate_community_name: "Total length is 0 to
// 240 octets").
const MaxCommunityLen = 240

// Append appends the block: SNMPControl, the two names each preceded by
// its length octet, and zero padding to four octets from the start of the
// block, as this package pads its other blocks. (p-net appends four zero
// octets whatever the names' lengths; Wireshark skips whatever padding
// the block length leaves.) It panics when a name is longer than 255
// octets, which its length octet cannot express.
func (c *CIMSNMPAdjust) Append(b []byte) []byte {
	b, s := beginBlock(b, BlockCIMSNMPAdjust, 1, 0)
	b = appendU16(b, uint16(c.Control))
	b = appendCommunity(b, "SNMPReadOnlyCommunityName", c.ReadOnlyCommunity)
	b = appendCommunity(b, "SNMPReadWriteCommunityName", c.ReadWriteCommunity)
	b = pad4(b, s)
	return endBlock(b, s)
}

func appendCommunity(b []byte, what, s string) []byte {
	if len(s) > math.MaxUint8 {
		panic(tooLarge(what, len(s), math.MaxUint8))
	}
	return append(append(b, uint8(len(s))), s...)
}

// DecodeCIMSNMPAdjust decodes a CIMSNMPAdjust block. Zero octets of
// padding may follow the names, as many as the block length leaves
// (Wireshark skips them; p-net ignores them and sends four).
func DecodeCIMSNMPAdjust(blk RawBlock) (CIMSNMPAdjust, error) {
	var c CIMSNMPAdjust
	if blk.Header.Type != BlockCIMSNMPAdjust {
		return c, fmt.Errorf("pnio: %w: %s instead of CIMSNMPAdjust", profinet.ErrMalformed, blk.Header.Type)
	}
	if err := checkVersion(blk, 1, 0); err != nil {
		return c, err
	}
	r := newReader(blk.Body, "CIMSNMPAdjust")
	c.Control = SNMPControl(r.u16())
	c.ReadOnlyCommunity = r.string8()
	c.ReadWriteCommunity = r.string8()
	if err := r.padding(); err != nil {
		return CIMSNMPAdjust{}, err
	}
	return c, nil
}

// padding consumes the zero octets of padding at the end of a block body
// and fails on anything else.
func (r *reader) padding() error {
	if r.err != nil {
		return r.err
	}
	for _, v := range r.rest() {
		if v != 0 {
			return fmt.Errorf("pnio: %w: %s: padding is not zero", profinet.ErrMalformed, r.ctx)
		}
	}
	return nil
}

// Validate checks c as p-net checks a write of CIMSNMPAdjust
// (pf_snmp_validate_config and pf_snmp_validate_community_name in
// src/common/pf_snmp.c of p-net 67301c5fc7): a known SNMPControl; for
// SNMPDisabled both names empty; for SNMPReadOnly an empty read-write
// name; each name at most MaxCommunityLen octets of letters, digits, '.'
// and '-', neither starting nor ending with '.' or '-'. An empty name is
// valid: p-net documents it as "keep existing name". It returns an error
// matching profinet.ErrInvalidConfig.
func (c CIMSNMPAdjust) Validate() error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("pnio: CIMSNMPAdjust: %w: "+format, append([]any{profinet.ErrInvalidConfig}, args...)...)
	}
	switch c.Control {
	case SNMPDisabled:
		if c.ReadOnlyCommunity != "" || c.ReadWriteCommunity != "" {
			return bad("community names with SNMP disabled")
		}
	case SNMPReadOnly:
		if c.ReadWriteCommunity != "" {
			return bad("a read-write community name with read-only SNMP")
		}
	case SNMPReadWrite:
	default:
		return bad("%s", c.Control)
	}
	for _, n := range []string{c.ReadOnlyCommunity, c.ReadWriteCommunity} {
		if err := validCommunity(n); err != nil {
			return bad("%v", err)
		}
	}
	return nil
}

func validCommunity(n string) error {
	if n == "" {
		return nil
	}
	if len(n) > MaxCommunityLen {
		return fmt.Errorf("community name of %d octets (at most %d)", len(n), MaxCommunityLen)
	}
	for i := 0; i < len(n); i++ {
		ch := n[i]
		ok := ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '.' || ch == '-'
		if !ok {
			return fmt.Errorf("community name with octet 0x%02X", ch)
		}
	}
	if edge := n[0]; edge == '.' || edge == '-' {
		return fmt.Errorf("community name starting with %q", edge)
	}
	if edge := n[len(n)-1]; edge == '.' || edge == '-' {
		return fmt.Errorf("community name ending with %q", edge)
	}
	return nil
}

// CIMSNMPReal is the CIMSNMPReal block (record 0x8201): the SNMP access
// a device grants now.
type CIMSNMPReal struct {
	Control SNMPControl
}

// Append appends the block (SNMPControl only, no padding, as p-net
// writes it and Wireshark reads it).
func (c *CIMSNMPReal) Append(b []byte) []byte {
	b, s := beginBlock(b, BlockCIMSNMPReal, 1, 0)
	b = appendU16(b, uint16(c.Control))
	return endBlock(b, s)
}

// DecodeCIMSNMPReal decodes a CIMSNMPReal block; zero octets of padding
// may follow.
func DecodeCIMSNMPReal(blk RawBlock) (CIMSNMPReal, error) {
	var c CIMSNMPReal
	if blk.Header.Type != BlockCIMSNMPReal {
		return c, fmt.Errorf("pnio: %w: %s instead of CIMSNMPReal", profinet.ErrMalformed, blk.Header.Type)
	}
	if err := checkVersion(blk, 1, 0); err != nil {
		return c, err
	}
	r := newReader(blk.Body, "CIMSNMPReal")
	c.Control = SNMPControl(r.u16())
	if err := r.padding(); err != nil {
		return CIMSNMPReal{}, err
	}
	return c, nil
}
