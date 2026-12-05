// SPDX-License-Identifier: MIT

package logx

import (
	"os"
	"os/exec"
	"testing"
	"time"
)

type throwingLogger struct{}

func (throwingLogger) Debugf(string, ...any) { panic("logger") }
func (throwingLogger) Infof(string, ...any)  { panic("logger") }
func (throwingLogger) Warnf(string, ...any)  { panic("logger") }
func (throwingLogger) Errorf(string, ...any) { panic("logger") }

type signalLogger chan struct{}

func (s signalLogger) Debugf(string, ...any) { close(s) }
func (s signalLogger) Infof(string, ...any)  { close(s) }
func (s signalLogger) Warnf(string, ...any)  { close(s) }
func (s signalLogger) Errorf(string, ...any) { close(s) }

// TestLoggerPanicKeepsTheProcess: a Logger that panics does not end the
// process, and the lane delivers the next entry. It runs in a child
// process, which a panic would end.
func TestLoggerPanicKeepsTheProcess(t *testing.T) {
	if os.Getenv("LOGX_PANIC_CHILD") == "1" {
		l := NewLane()
		l.Logger(throwingLogger{}).Infof("first")
		next := make(signalLogger)
		l.Logger(next).Infof("second")
		select {
		case <-next:
		case <-time.After(10 * time.Second):
			os.Exit(2)
		}
		l.Close(time.Second)
		os.Exit(0)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestLoggerPanicKeepsTheProcess$")
	cmd.Env = append(os.Environ(), "LOGX_PANIC_CHILD=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the process ended: %v\n%.300s", err, out)
	}
}
