// SPDX-License-Identifier: MIT

package pnio

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/otfabric/go-profinet"
)

func TestCIMSNMPAdjustGolden(t *testing.T) {
	for _, tc := range []struct {
		name string
		c    CIMSNMPAdjust
		hex  string
	}{
		// BlockType 0x0300, BlockLength 16, version 1.0, SNMPControl 1,
		// "public1" (7), "" (0), three octets of padding to 20.
		{"read-only", CIMSNMPAdjust{Control: SNMPReadOnly, ReadOnlyCommunity: "public1"},
			"03 00 00 10 01 00 00 01 07 70 75 62 6c 69 63 31 00 00 00 00"},
		// Disabled, no names: 10 octets, padded to 12.
		{"disabled", CIMSNMPAdjust{Control: SNMPDisabled}, "03 00 00 08 01 00 00 00 00 00 00 00"},
		// Read-write: "ro" and "rw-1", 6+2+1+2+1+4 = 16 octets, no padding.
		{"read-write", CIMSNMPAdjust{Control: SNMPReadWrite, ReadOnlyCommunity: "ro", ReadWriteCommunity: "rw-1"},
			"03 00 00 0c 01 00 00 02 02 72 6f 04 72 77 2d 31"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if b := hex.EncodeToString(tc.c.Append(nil)); b != strings.ReplaceAll(tc.hex, " ", "") {
				t.Fatalf("encode %s", b)
			}
			got, err := DecodeCIMSNMPAdjust(oneBlock(t, unhex(t, tc.hex)))
			if err != nil || got != tc.c {
				t.Fatalf("%+v %v", got, err)
			}
		})
	}
}

func TestCIMSNMPAdjustPNetReadResponse(t *testing.T) {
	// p-net's read response: SNMPControl, two empty names and four zero
	// octets (pf_put_snmp_cim_snmp_adjust), BlockLength 10.
	got, err := DecodeCIMSNMPAdjust(oneBlock(t, unhex(t, "03 00 00 0a 01 00 00 01 00 00 00 00 00 00")))
	if err != nil || got != (CIMSNMPAdjust{Control: SNMPReadOnly}) {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestCIMSNMPAdjustDecodeErrors(t *testing.T) {
	for _, tc := range []struct {
		name, hex string
		status    bool
	}{
		{"type", "03 02 00 04 01 00 00 01", false},
		{"version high", "03 00 00 08 02 00 00 00 00 00 00 00", true},
		{"version low", "03 00 00 08 01 01 00 00 00 00 00 00", true},
		{"short control", "03 00 00 03 01 00 00", false},
		{"name past the end", "03 00 00 08 01 00 00 01 09 41 41 41", false},
		{"no second name", "03 00 00 06 01 00 00 01 01 41", false},
		{"padding not zero", "03 00 00 08 01 00 00 00 00 00 00 01", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeCIMSNMPAdjust(oneBlock(t, unhex(t, tc.hex)))
			if err == nil {
				t.Fatal("decoded")
			}
			if _, ok := errors.AsType[*StatusError](err); ok != tc.status {
				t.Fatalf("status error %v: %v", ok, err)
			}
			if !tc.status && !errors.Is(err, profinet.ErrMalformed) {
				t.Fatalf("not malformed: %v", err)
			}
		})
	}
}

func TestCIMSNMPAdjustAppendPanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("no panic")
		} else if err, ok := r.(error); !ok || !errors.Is(err, profinet.ErrInvalidConfig) {
			t.Fatalf("panic %v", r)
		}
	}()
	c := CIMSNMPAdjust{Control: SNMPReadWrite, ReadWriteCommunity: strings.Repeat("a", 256)}
	c.Append(nil)
}

func TestCIMSNMPAdjustValidate(t *testing.T) {
	long := strings.Repeat("a", MaxCommunityLen)
	for _, tc := range []struct {
		c  CIMSNMPAdjust
		ok bool
	}{
		{CIMSNMPAdjust{Control: SNMPDisabled}, true},
		{CIMSNMPAdjust{Control: SNMPDisabled, ReadOnlyCommunity: "a"}, false},
		{CIMSNMPAdjust{Control: SNMPDisabled, ReadWriteCommunity: "a"}, false},
		{CIMSNMPAdjust{Control: SNMPReadOnly}, true},
		{CIMSNMPAdjust{Control: SNMPReadOnly, ReadOnlyCommunity: "Plant-1.a"}, true},
		{CIMSNMPAdjust{Control: SNMPReadOnly, ReadOnlyCommunity: "a", ReadWriteCommunity: "b"}, false},
		{CIMSNMPAdjust{Control: SNMPReadWrite, ReadOnlyCommunity: "a", ReadWriteCommunity: "b"}, true},
		{CIMSNMPAdjust{Control: SNMPReadWrite, ReadOnlyCommunity: long, ReadWriteCommunity: long}, true},
		{CIMSNMPAdjust{Control: SNMPReadWrite, ReadOnlyCommunity: long + "a"}, false},
		{CIMSNMPAdjust{Control: SNMPReadWrite, ReadWriteCommunity: "a b"}, false},
		{CIMSNMPAdjust{Control: SNMPReadWrite, ReadWriteCommunity: "-a"}, false},
		{CIMSNMPAdjust{Control: SNMPReadWrite, ReadWriteCommunity: ".a"}, false},
		{CIMSNMPAdjust{Control: SNMPReadWrite, ReadOnlyCommunity: "a-"}, false},
		{CIMSNMPAdjust{Control: SNMPReadWrite, ReadOnlyCommunity: "a."}, false},
		{CIMSNMPAdjust{Control: SNMPReadWrite, ReadOnlyCommunity: "ä"}, false},
		{CIMSNMPAdjust{Control: 3}, false},
	} {
		err := tc.c.Validate()
		if (err == nil) != tc.ok {
			t.Errorf("%+v: %v", tc.c, err)
		}
		if err != nil && !errors.Is(err, profinet.ErrInvalidConfig) {
			t.Errorf("%+v: %v is not ErrInvalidConfig", tc.c, err)
		}
	}
}

func TestCIMSNMPRealGolden(t *testing.T) {
	const v = "03 02 00 04 01 00 00 02"
	c := CIMSNMPReal{Control: SNMPReadWrite}
	if b := hex.EncodeToString(c.Append(nil)); b != strings.ReplaceAll(v, " ", "") {
		t.Fatalf("encode %s", b)
	}
	got, err := DecodeCIMSNMPReal(oneBlock(t, unhex(t, v)))
	if err != nil || got != c {
		t.Fatalf("%+v %v", got, err)
	}
	// Padding is accepted.
	if got, err := DecodeCIMSNMPReal(oneBlock(t, unhex(t, "03 02 00 06 01 00 00 01 00 00"))); err != nil || got.Control != SNMPReadOnly {
		t.Fatalf("%+v %v", got, err)
	}
	for _, bad := range []string{"03 00 00 04 01 00 00 01", "03 02 00 04 02 00 00 01", "03 02 00 03 01 00 00", "03 02 00 05 01 00 00 01 07"} {
		if _, err := DecodeCIMSNMPReal(oneBlock(t, unhex(t, bad))); err == nil {
			t.Errorf("%s decoded", bad)
		}
	}
}

func TestSNMPControlString(t *testing.T) {
	for c, want := range map[SNMPControl]string{SNMPDisabled: "disabled", SNMPReadOnly: "read-only", SNMPReadWrite: "read-write", 3: "SNMPControl(3)"} {
		if got := c.String(); got != want {
			t.Errorf("%d: %q", uint16(c), got)
		}
	}
}

func FuzzCIMSNMP(f *testing.F) {
	for _, c := range []CIMSNMPAdjust{{Control: SNMPReadOnly, ReadOnlyCommunity: "public"}, {Control: SNMPReadWrite, ReadOnlyCommunity: "a", ReadWriteCommunity: "bb"}} {
		f.Add(c.Append(nil))
	}
	f.Add((&CIMSNMPReal{Control: SNMPReadOnly}).Append(nil))
	f.Fuzz(func(t *testing.T, b []byte) {
		blk, _, err := ReadBlock(b)
		if err != nil {
			return
		}
		for _, typ := range []BlockType{BlockCIMSNMPAdjust, BlockCIMSNMPReal} {
			blk.Header.Type = typ
			if v, err := DecodeCIMSNMPAdjust(blk); err == nil {
				_ = v.Validate()
				stable(t, "CIMSNMPAdjust", v, func(v CIMSNMPAdjust) []byte { return v.Append(nil) }, DecodeCIMSNMPAdjust)
			}
			if v, err := DecodeCIMSNMPReal(blk); err == nil {
				stable(t, "CIMSNMPReal", v, func(v CIMSNMPReal) []byte { return v.Append(nil) }, DecodeCIMSNMPReal)
			}
		}
	})
}
