// SPDX-License-Identifier: MIT

package dcp

import (
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/ethernet"
)

// holdLogger blocks every call until the test releases it.
type holdLogger struct {
	once    sync.Once
	entered chan struct{}
	gate    chan struct{}
}

func (l *holdLogger) hold()                 { l.once.Do(func() { close(l.entered) }); <-l.gate }
func (l *holdLogger) Debugf(string, ...any) { l.hold() }
func (l *holdLogger) Infof(string, ...any)  { l.hold() }
func (l *holdLogger) Warnf(string, ...any)  { l.hold() }
func (l *holdLogger) Errorf(string, ...any) { l.hold() }

// TestResponderLoggerDoesNotStopIdentify: while the Logger blocks on the
// report of a malformed frame, the responder answers Identify.
func TestResponderLoggerDoesNotStopIdentify(t *testing.T) {
	lg := &holdLogger{entered: make(chan struct{}), gate: make(chan struct{})}
	defer close(lg.gate)
	_, raw, _ := responderEnv(t, testStation(), ResponderOptions{NoResponseDelay: true, Logger: lg}, devMAC, 0)
	raw.sendPayload(t, devMAC, []byte{0xFE, 0xFE, 0x05, 0x00, 0, 0, 0, 1, 0, 0, 0xFF, 0xFF})
	select {
	case <-lg.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("not logged")
	}
	raw.send(t, ethernet.DCPIdentifyMulticast, &Frame{FrameID: FrameIDIdentifyRequest, Service: ServiceIdentify, Type: TypeRequest, Xid: 1, ResponseDelay: 1, Blocks: FilterAll()})
	if _, f, ok := raw.recv(t, 2*time.Second); !ok || f.FrameID != FrameIDIdentifyResponse {
		t.Fatal("Identify not answered while the Logger blocks")
	}
}
