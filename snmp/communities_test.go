// SPDX-License-Identifier: MIT

package snmp

import (
	"errors"
	"testing"

	"github.com/otfabric/go-profinet"
)

// TestSetCommunities: the communities replace Config's, each reads; with
// none the agent drops every request unread and counts it as Disabled
// only; an empty community is refused and changes nothing.
func TestSetCommunities(t *testing.T) {
	a := newTestAgent(t, Config{})
	get := func(c string) bool {
		m := req(Version2c, PDUGetRequest, oidSysDescr)
		m.Community = []byte(c)
		_, ok := exchange(t, a, m)
		return ok
	}
	if !get("public") || get("ro") {
		t.Fatal("before")
	}
	if err := a.SetCommunities("ro", "rw"); err != nil {
		t.Fatal(err)
	}
	if get("public") || !get("ro") || !get("rw") {
		t.Fatal("after")
	}
	// A SetRequest with either community is answered as read-only.
	m := req(Version2c, PDUSetRequest, oidSysDescr)
	m.Community = []byte("rw")
	if r, ok := exchange(t, a, m); !ok || r.PDU.ErrorStatus == NoError {
		t.Fatalf("set: %+v %v", r.PDU, ok)
	}
	if err := a.SetCommunities("x", ""); !errors.Is(err, profinet.ErrInvalidConfig) {
		t.Fatalf("empty: %v", err)
	}
	if !get("ro") {
		t.Fatal("a refused change changed the communities")
	}
	before := a.Stats()
	if err := a.SetCommunities(); err != nil {
		t.Fatal(err)
	}
	if get("ro") || get("public") {
		t.Fatal("disabled agent answered")
	}
	after := a.Stats()
	if after.Disabled != 2 || after.InPkts != before.InPkts || after.InBadCommunityNames != before.InBadCommunityNames {
		t.Fatalf("stats %+v", after)
	}
	if err := a.SetCommunities("public"); err != nil || !get("public") {
		t.Fatalf("enabled again: %v", err)
	}
}
