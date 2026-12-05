// SPDX-License-Identifier: MIT

package rpc

import (
	"sync"
	"testing"
	"time"
)

// holdLogger blocks every call until the test releases it.
type holdLogger struct {
	once    sync.Once
	entered chan struct{}
	gate    chan struct{}
}

func newHoldLogger() *holdLogger {
	return &holdLogger{entered: make(chan struct{}), gate: make(chan struct{})}
}

func (l *holdLogger) hold()                 { l.once.Do(func() { close(l.entered) }); <-l.gate }
func (l *holdLogger) Debugf(string, ...any) { l.hold() }
func (l *holdLogger) Infof(string, ...any)  { l.hold() }
func (l *holdLogger) Warnf(string, ...any)  { l.hold() }
func (l *holdLogger) Errorf(string, ...any) { l.hold() }

// TestServerLoggerDoesNotStopTheReadLoop: while the Logger blocks on the
// report of a malformed packet, the server answers the next request.
func TestServerLoggerDoesNotStopTheReadLoop(t *testing.T) {
	lg := newHoldLogger()
	defer close(lg.gate)
	s, _, peer := memServer(t, ServerOptions{Logger: lg}, nil)
	addr := s.LocalAddr()
	if _, err := peer.WriteTo([]byte{0xde, 0xad}, addr); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lg.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("not logged")
	}
	peer.sendPkt(addr, reqHeader(NewRandomUUID(), 1), []byte("x"))
	if _, _, _, ok := peer.recv(2 * time.Second); !ok {
		t.Fatal("a request after a malformed packet is not answered while the Logger blocks")
	}
}
