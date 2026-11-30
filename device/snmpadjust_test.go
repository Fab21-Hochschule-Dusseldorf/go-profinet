// SPDX-License-Identifier: MIT

package device

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/dcp"
	"github.com/otfabric/go-profinet/model"
	"github.com/otfabric/go-profinet/pnio"
	"github.com/otfabric/go-profinet/snmp"
	"github.com/otfabric/go-profinet/store"
)

// snmpAsk sends one GetRequest of sysName with community c and reports
// whether the agent answered.
func snmpAsk(t *testing.T, conn net.PacketConn, c string) bool {
	t.Helper()
	m := snmp.Message{Version: snmp.Version2c, Community: []byte(c), PDU: snmp.PDU{Type: snmp.PDUGetRequest, RequestID: 5,
		VarBinds: []snmp.VarBind{{Name: snmp.MustParseOID("1.3.6.1.2.1.1.5.0"), Value: snmp.Null()}}}}
	b, err := m.AppendTo(nil)
	if err != nil {
		t.Fatal(err)
	}
	dst := &net.UDPAddr{IP: net.ParseIP(devIP).To4(), Port: snmp.Port}
	buf := make([]byte, 2000)
	for range 2 {
		if _, err := conn.WriteTo(b, dst); err != nil {
			t.Fatal(err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		if _, _, err := conn.ReadFrom(buf); err == nil {
			return true
		}
	}
	return false
}

// agentAccepts reports whether the agent answers a GetRequest with
// community c (without the network: a restarted device shares the
// address of the closed one on the test network).
func agentAccepts(t *testing.T, a *snmp.Agent, c string) bool {
	t.Helper()
	m := snmp.Message{Version: snmp.Version2c, Community: []byte(c), PDU: snmp.PDU{Type: snmp.PDUGetRequest, RequestID: 5,
		VarBinds: []snmp.VarBind{{Name: snmp.MustParseOID("1.3.6.1.2.1.1.5.0"), Value: snmp.Null()}}}}
	b, err := m.AppendTo(nil)
	if err != nil {
		t.Fatal(err)
	}
	return a.Handle(b) != nil
}

func snmpConn(t *testing.T, n *tnet) net.PacketConn {
	t.Helper()
	cn := n.node("192.168.0.3")
	conn, err := cn.stack.ListenPacket(context.Background(), "udp4", ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func adjustable(st store.Store) func(*Config) {
	return func(c *Config) {
		c.SNMP = &SNMPConfig{Community: "public", Adjustable: true}
		c.Store, c.StoreKey = st, "snmp"
	}
}

func snmpAdjust(c pnio.SNMPControl, ro, rw string) []byte {
	return (&pnio.CIMSNMPAdjust{Control: c, ReadOnlyCommunity: ro, ReadWriteCommunity: rw}).Append(nil)
}

func readReal(t *testing.T, x *pdevPeer) pnio.SNMPControl {
	t.Helper()
	b, err := x.read(model.SubslotInterface, pnio.IndexCIMSNMPReal)
	if err != nil {
		t.Fatal(err)
	}
	blk, _, err := pnio.ReadBlock(b)
	if err != nil {
		t.Fatal(err)
	}
	r, err := pnio.DecodeCIMSNMPReal(blk)
	if err != nil {
		t.Fatal(err)
	}
	return r.Control
}

// TestSNMPAdjust: a controller reads the SNMP access, replaces the
// community, adds a read-write one, disables the agent and enables it
// again; each write is stored, a restarted device keeps it and a
// ResetToFactory of the communication parameters returns to the
// configuration.
func TestSNMPAdjust(t *testing.T) {
	n := newNet(t)
	st := store.NewMemory()
	d, _ := n.device(nil, adjustable(st))
	x := newPDevPeer(t, n, d)
	conn := snmpConn(t, n)
	const ifc = model.SubslotInterface

	if got := readReal(t, x); got != pnio.SNMPReadOnly {
		t.Fatalf("real %s", got)
	}
	if b, err := x.read(ifc, pnio.IndexCIMSNMPAdjust); err != nil || len(b) != 0 {
		t.Fatalf("adjust before a write: % x %v", b, err)
	}
	if !snmpAsk(t, conn, "public") {
		t.Fatal("configured community")
	}

	// Refused writes change nothing.
	wantStatus(t, x.write(model.SubslotPort1, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPReadOnly, "a", "")), pnio.RWInvalidIndex, 0)
	if _, err := x.read(model.SubslotPort1, pnio.IndexCIMSNMPReal); err == nil {
		t.Fatal("CIMSNMPReal of a port")
	}
	wantStatus(t, x.write(ifc, pnio.IndexCIMSNMPReal, (&pnio.CIMSNMPReal{}).Append(nil)), pnio.RWAccessDenied, 0)
	wantStatus(t, x.write(ifc, pnio.IndexCIMSNMPAdjust, []byte{3, 0}), pnio.RWWriteLength, 0)
	wantStatus(t, x.write(ifc, pnio.IndexCIMSNMPAdjust, (&pnio.CIMSNMPReal{}).Append(nil)), pnio.RWInvalidParameter, 0)
	wantStatus(t, x.write(ifc, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPDisabled, "a", "")), pnio.RWInvalidParameter, 0)
	wantStatus(t, x.write(ifc, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPReadOnly, "bad name", "")), pnio.RWInvalidParameter, 0)
	if !snmpAsk(t, conn, "public") || readReal(t, x) != pnio.SNMPReadOnly {
		t.Fatal("a refused write changed the access")
	}

	// A new read-only community.
	if err := x.write(ifc, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPReadOnly, "plant1", "")); err != nil {
		t.Fatal(err)
	}
	if snmpAsk(t, conn, "public") || !snmpAsk(t, conn, "plant1") {
		t.Fatal("read-only community not replaced")
	}
	b, err := x.read(ifc, pnio.IndexCIMSNMPAdjust)
	blk, _, _ := pnio.ReadBlock(b)
	if a, derr := pnio.DecodeCIMSNMPAdjust(blk); err != nil || derr != nil || a != (pnio.CIMSNMPAdjust{Control: pnio.SNMPReadOnly}) {
		t.Fatalf("adjust read %+v %v %v: the names are not disclosed", a, err, derr)
	}
	if p := stored(t, st, "snmp"); p.SNMP == nil || *p.SNMP != (storedSNMP{Control: pnio.SNMPReadOnly, ReadOnly: "plant1"}) {
		t.Fatalf("stored %+v", p.SNMP)
	}

	// Read-write keeps the read-only name (empty) and adds one.
	if err := x.write(ifc, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPReadWrite, "", "rw1")); err != nil {
		t.Fatal(err)
	}
	if !snmpAsk(t, conn, "plant1") || !snmpAsk(t, conn, "rw1") || readReal(t, x) != pnio.SNMPReadWrite {
		t.Fatal("read-write")
	}

	// Disabled: nothing answers, the requests are counted as such.
	if err := x.write(ifc, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPDisabled, "", "")); err != nil {
		t.Fatal(err)
	}
	if snmpAsk(t, conn, "plant1") || snmpAsk(t, conn, "rw1") || readReal(t, x) != pnio.SNMPDisabled || d.snmpA.Stats().Disabled == 0 {
		t.Fatal("disabled")
	}

	// Enabled again with the names kept; the read-write one is no longer
	// accepted with read-only access.
	if err := x.write(ifc, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPReadOnly, "", "")); err != nil {
		t.Fatal(err)
	}
	if !snmpAsk(t, conn, "plant1") || snmpAsk(t, conn, "rw1") {
		t.Fatal("enabled again")
	}

	// A restarted device keeps the access.
	_ = d.Close()
	d2, _ := n.device(nil, adjustable(st))
	if agentAccepts(t, d2.snmpA, "public") || !agentAccepts(t, d2.snmpA, "plant1") {
		t.Fatalf("restarted: %v", d2.StoreError())
	}

	// ResetToFactory of the communication parameters returns to the
	// configuration.
	if code := (station{d2}).ResetToFactory(dcp.ResetCommunication); code != dcp.BlockErrorNone {
		t.Fatal(code)
	}
	if !agentAccepts(t, d2.snmpA, "public") || agentAccepts(t, d2.snmpA, "plant1") {
		t.Fatal("after reset")
	}
	if p := stored(t, st, "snmp"); p.SNMP != nil {
		t.Fatalf("stored after reset %+v", p.SNMP)
	}
}

// TestSNMPAdjustReadWriteFirst: read-write as the first write without a
// read-write name keeps the configured community and adds none.
func TestSNMPAdjustReadWriteFirst(t *testing.T) {
	n := newNet(t)
	d, _ := n.device(nil, func(c *Config) { c.SNMP = &SNMPConfig{Community: "public", Adjustable: true} })
	x := newPDevPeer(t, n, d)
	conn := snmpConn(t, n)
	if err := x.write(model.SubslotInterface, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPReadWrite, "", "")); err != nil {
		t.Fatal(err)
	}
	if !snmpAsk(t, conn, "public") || readReal(t, x) != pnio.SNMPReadWrite {
		t.Fatal("read-write")
	}
}

// TestSNMPNotAdjustable: without Adjustable the records are not the
// device's: a write is refused as before, a read goes to the handler; a
// stored access is ignored.
func TestSNMPNotAdjustable(t *testing.T) {
	n := newNet(t)
	st := store.NewMemory()
	b, _ := json.Marshal(persisted{Version: persistVersion, SNMP: &storedSNMP{Control: pnio.SNMPReadOnly, ReadOnly: "plant1"}})
	if err := st.Save(context.Background(), "snmp", b); err != nil {
		t.Fatal(err)
	}
	h := newRecHandler()
	d, _ := n.device(h, func(c *Config) {
		c.SNMP = &SNMPConfig{Community: "public"}
		c.Store, c.StoreKey = st, "snmp"
	})
	x := newPDevPeer(t, n, d)
	conn := snmpConn(t, n)
	if !snmpAsk(t, conn, "public") || snmpAsk(t, conn, "plant1") || d.StoreError() != nil {
		t.Fatalf("stored access used: %v", d.StoreError())
	}
	wantStatus(t, x.write(model.SubslotInterface, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPReadOnly, "a", "")), pnio.RWInvalidIndex, 0)
	if _, err := x.read(model.SubslotInterface, pnio.IndexCIMSNMPReal); err == nil {
		t.Fatal("served without Adjustable")
	}
	// Without SNMP at all, the same.
	n2 := newNet(t)
	d2, _ := n2.device(nil)
	x2 := newPDevPeer(t, n2, d2)
	wantStatus(t, x2.write(model.SubslotInterface, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPReadOnly, "a", "")), pnio.RWInvalidIndex, 0)
}

// failAfter is a store whose saves fail after the first n.
type failAfter struct {
	*store.Memory
	left atomic.Int32
}

func (s *failAfter) Save(ctx context.Context, key string, v []byte) error {
	if s.left.Add(-1) < 0 {
		return errors.New("disk full")
	}
	return s.Memory.Save(ctx, key, v)
}

// TestSNMPAdjustStoreFailure: a write that cannot be saved is an
// application write error and changes nothing; a reset whose SNMP part
// cannot be saved is a resource error.
func TestSNMPAdjustStoreFailure(t *testing.T) {
	n := newNet(t)
	st := &failAfter{Memory: store.NewMemory()}
	st.left.Store(1)
	d, _ := n.device(nil, adjustable(st))
	x := newPDevPeer(t, n, d)
	conn := snmpConn(t, n)
	if err := x.write(model.SubslotInterface, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPReadOnly, "plant1", "")); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, x.write(model.SubslotInterface, pnio.IndexCIMSNMPAdjust, snmpAdjust(pnio.SNMPDisabled, "", "")), pnio.RWWriteError, 0)
	if !snmpAsk(t, conn, "plant1") {
		t.Fatal("a failed write changed the access")
	}
	// The reset's first save (name, IP) succeeds, the SNMP one fails.
	st.left.Store(1)
	if code := (station{d}).ResetToFactory(dcp.ResetCommunication); code != dcp.BlockErrorResource {
		t.Fatalf("reset: %v", code)
	}
}

// TestSNMPAdjustStoredInvalid: a stored access that does not validate is
// a store error; the device starts from the configuration.
func TestSNMPAdjustStoredInvalid(t *testing.T) {
	for _, s := range []storedSNMP{{Control: 3, ReadOnly: "a"}, {Control: pnio.SNMPReadOnly}} {
		n := newNet(t)
		st := store.NewMemory()
		b, _ := json.Marshal(persisted{Version: persistVersion, SNMP: &s})
		if err := st.Save(context.Background(), "snmp", b); err != nil {
			t.Fatal(err)
		}
		d, _ := n.device(nil, adjustable(st))
		if d.StoreError() == nil || d.snmpAdj != nil {
			t.Fatalf("%+v: %v", s, d.StoreError())
		}
	}
}

// TestSNMPAdjustBeforeAgent: the RPC server runs before the agent starts,
// so an access may change while there is no agent yet; it is kept and the
// agent gets it when it starts (startSNMP).
func TestSNMPAdjustBeforeAgent(t *testing.T) {
	d := &Device{cfg: Config{SNMP: &SNMPConfig{Community: "public", Adjustable: true}}}
	d.snmpAdj = &storedSNMP{Control: pnio.SNMPDisabled, ReadOnly: "a"}
	if err := d.resetSNMP(); err != nil || d.snmpAdj != nil || d.snmpA != nil {
		t.Fatalf("reset %v %+v", err, d.snmpAdj)
	}
}

// TestRejectDCPSet: an AR whose Connect sets RejectDCPsetRequests makes
// the device refuse DCP Set requests but Signal until it ends; ARInfo
// reports the bit.
func TestRejectDCPSet(t *testing.T) {
	n := newNet(t)
	d, _ := n.device(nil)
	cli := n.dcpClient()
	ctx := context.Background()
	mac := d.mux.HardwareAddr()
	p := n.peer(d, "192.168.0.5", true)
	plain := p.ioCAR()
	p.establish(plain)
	if ars := d.ARs(); len(ars) != 1 || ars[0].RejectDCPSet || (station{d}).RejectSets() {
		t.Fatalf("plain AR %+v", ars)
	}
	if err := p.release(plain); err != nil {
		t.Fatal(err)
	}
	req := p.ioCAR()
	req.AR.Properties |= pnio.ARPropRejectDCPSet
	p.establish(req)
	if ars := d.ARs(); len(ars) != 1 || !ars[0].RejectDCPSet {
		t.Fatalf("ARs %+v", ars)
	}
	var be *dcp.SetError
	if err := cli.SetName(ctx, mac, "other", true); !errors.As(err, &be) || be.Code != dcp.BlockErrorSetNotPossible {
		t.Fatalf("set name: %v", err)
	}
	if err := cli.Signal(ctx, mac); err != nil {
		t.Fatalf("signal: %v", err)
	}
	if d.StationName() != "dut" || len(d.ARs()) != 1 {
		t.Fatal("the Set changed the device")
	}
	if err := p.release(req); err != nil {
		t.Fatal(err)
	}
	eventually(t, 5*time.Second, "AR gone", func() bool { return len(d.ARs()) == 0 })
	if err := cli.SetName(ctx, mac, "other", true); err != nil {
		t.Fatalf("set name after the AR: %v", err)
	}
}
