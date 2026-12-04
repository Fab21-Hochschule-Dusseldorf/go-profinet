# Observability

go-profinet reports what it does through a logger, a metrics callback
interface and counters on every component. It has no metrics dependency:
export the callbacks and counters with the library of your choice
(Prometheus, OpenTelemetry, expvar).

## Logging

Every component takes an optional `profinet.Logger`:

```go
type Logger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
}
```

`profinet.NewSlogLogger(handler)` adapts a `log/slog` handler,
`profinet.NewStdLogger(*log.Logger)` the standard logger and
`profinet.NopLogger()` discards. The library finds
`profinet.ContextLogger` (`InfoContext`, …) and `profinet.FieldLogger`
(`With`, `DebugKV`, …) by a type assertion on the configured logger;
`NewSlogLogger` and `NewSlogFieldLogger` implement both. A wrapper around
such a logger must implement them itself to keep the fields and the
context.

- The entries that belong to a request (below) are a constant message with
  fields. They go to `ContextLogger` with the request's context, so that a
  handler can take trace and span identifiers from it; without one to
  `FieldLogger`; without that to the printf method of their level, as one
  line `message key=value ...`.
- The DCP audit event goes to `FieldLogger` (message `dcp audit`, fields
  `source`, `service`, `outcome`, `block`, `qualifier`, `error`), else to
  `Infof`.
- Every other entry (lifecycles, background goroutines, the transports)
  goes through the printf methods.

| Message | Level | Fields | Context |
|---|---|---|---|
| `rpc: handler failed` | Warn | `opnum`, `source`, `error` | the handler's: an `rpc.Handler` panicked or called `runtime.Goexit` |
| `rpc: handler error`, `rpc: response not sent` | Warn | `opnum`, `source`, `error` | the handler's |
| `device: connect rejected` | Warn | `source`, `error` | the Connect's (the RPC handler's) |
| `device: connect: input IOCR does not fit`, `… output IOCR …` | Warn | `source`, `error` | the Connect's |
| `device: AR established` | Info | `ar`, `type`, `controller`, `source` | the Connect's |
| `device: decision failed` | Warn | `op`, `source`, `error` | the decision's (`Config.Authorize`) |
| `device: undelivered diagnosis alarms dropped` | Info | `slot`, `subslot`, `dropped` | the caller's of `AddDiagnosis` or `RemoveDiagnosis`; the device's own for a port mismatch it found |
| `dcp: Set decision failed` | Warn | `source`, `block`, `error` | the decision's (`Policy.Authorize`) |
| `dcp: identify response dropped` | Debug | `source`, `error` | the caller's of `Identify` |
| `dcp: set not allowed`, `dcp: SetAllowlist.Refused failed` | Warn | `dst`, `block`; `error` | the caller's of the Set |
| `controller: not allowed`, `controller: Allowlist.Refused failed` | Warn | `op`, `station`, `addr`, `record`; `error` | the caller's of the refused call |
| `controller: re-parameterized` | Info | `station`, `parameters` | the caller's of `Reparameterize` |

| Level | What is logged |
|-------|----------------|
| Debug | state transitions of controller lifecycles and device ARs, dropped or undecodable DCP frames, alarm transport details, release and abort details |
| Info | an AR running (controller) or established, released, aborted or idle-released (device), an IP address assigned with DCP |
| Warn | failures the component recovers from: a lifecycle failure and its retry with the backoff, a rejected Connect, a CM activity timeout, an expired data hold timer, a failed ApplicationReady, a DCP response queue overflow, a failing socket read |

Errors are returned to the caller, not logged at an Error level.

Logging is never on a cyclic hot path: the provider and consumer count,
they do not log per frame. The scheduler and the dispatcher do not log at
all (since v0.28.2): an expired data hold timer is logged with the abort
it causes, and a change of the primary AR of an AR set is reported by
`Device.SystemRedundancy`, not logged.

A device and a controller deliver their entries to `Config.Logger` (and a
controller's `Config.DCP.Logger`) on a goroutine of their own, in their
order, through a queue of 256 entries (since v0.28.2; `NopLogger` and a
nil Logger take none): no goroutine of theirs, cyclic, RPC or DCP, waits
for the Logger. When the Logger has a `DebugEnabled` method
(`NewSlogLogger`'s), they keep its answer and skip debug entries without
formatting them while it is false, asking again after each entry
delivered. An entry that does not fit is dropped, and
the Logger receives "log: N entries dropped" before the next entry it
gets. `Close` waits at most one second for the Logger to take the entries
still queued; past that they are dropped, and a Logger call in progress
ends on the queue's goroutine. Components used on their own (`rpc`,
`dcp`, `alarm`, `mrp`, `snmp`, `lldp`) call their Logger on the calling
goroutine.

## Metrics

`controller.Config.Metrics` and `device.Config.Metrics` take a
`profinet.Metrics`; embed `profinet.NopMetrics` and implement the callbacks
you need. They run synchronously on the protocol path and must not block.
A configured Metrics runs on a goroutine of its own while the protocol
goroutine waits for it: a method that panics or calls `runtime.Goexit` is
logged and changes nothing the library does.

| Callback | Controller | Device |
|----------|------------|--------|
| `OnStateChange(station, from, to, err)` | every lifecycle transition of a device (`Offline` … `Running`, `Stopped`), with the error of a failure | every AR transition (`Parameterizing` … `Data`, `Closed`) |
| `OnConnect(station, d, err)` | a Connect answered or failed, with its round trip | a Connect from a controller decided, before its answer is sent (err: the refusal) |
| `OnAbort(station, err)` | an AR that ended without a release (watchdog, abort by the device, lost AR) | an AR aborted (data hold, CM activity timeout, alarm transport) |
| `OnRecord(station, op, index, d, err)` | `ReadRecord`, `WriteRecord`, `WriteMultiple` (index 0xE040), `ReadIM0`, `ReadDiagnosis`; not one the allow-list refused, which was not sent (`Allowlist.Refused` reports it) | every Read, ReadImplicit and Write it served, before its answer is sent (err: the refusal) |
| `OnAlarm(station, type, high)` | every alarm received | every alarm sent |
| `OnRetry(station, attempt, wait, err)` | the next connection attempt after a failure and its backoff | — |

`station` is the peer: the device's name on a controller, the controller's
on a device. Classify `err` with the sentinels ([ERRORS.md](ERRORS.md)) to
label a counter by result. [examples/observability](examples/observability/main.go)
keeps Prometheus-style counters this way.

## Counters

| Component | Method | Counters |
|-----------|--------|----------|
| `l2.Mux` | `Stats()` | `Received`, `Malformed`, `Unclaimed` (no subscription matched), `Overflow` (a subscription's queue was full), `Sent` |
| `dcp.Client` | `Malformed()` | DCP frames that did not decode |
| `dcp.Responder` | `Stats()` | `Identify`, `Get`, `Set`, `Malformed`, `Ignored` (not for this station), `RateLimited`, `Refused` (Set blocks refused, including those answered with "resource error" during another requester's transaction), `Callbacks` (`Policy.Authorize` and `Policy.Audit` running, and those `Close` abandoned) |
| `lldp.Agent` | `Sent()`, `Malformed()` | LLDP frames sent, frames that did not decode |
| `rpc.Client` | `Malformed()`, `Foreign()` | packets that did not decode, packets for a call from another host than the called one (dropped) |
| `rpc.Server` | `Stats()` | `Requests`, `Retransmits` (answered from the response cache), `Malformed`, `Rejected`, `Busy` (rejected with `StatusServerTooBusy`: no activity state free, a newer call on an executing activity, or no worker within `HandlerTimeout`), `Cancelled` (calls the client cancelled), `HandlerFailures` (calls whose handler panicked or called `runtime.Goexit`, answered with a FAULT) |
| `alarm.Manager` | `Malformed()`, `Unknown()` | RTA PDUs that did not decode, PDUs for no endpoint |
| `alarm.Endpoint` | `Stats()` | `Sent`, `Received`, `Retransmits`, `Duplicates`, `OutOfSequence`, `Acks`, `Nacks`, `Busy` |
| `rt.Provider` | `Stats()` | `Sent`, `SendErrors` |
| `rt.Consumer` | `Stats()` | `Received`, `Stale` (cycle counter did not advance), `Malformed`, `WrongSource`, `Expired` (watchdog), `LastCounter` |
| `rt.Task` | `Stats()` | `Cycles`, `Missed`, `MaxLateness`, `MeanLateness`, `MinInterval`, `MaxInterval`: the scheduling jitter of a provider or watchdog |
| `rt.Dispatcher` | `Unknown()` | cyclic frames for no consumer |
| `device.Device` | `Stats()` | the `dcp.Responder` and `rpc.Server` counters above, `UnknownFrames` (cyclic frames for no AR), per IOCAR (`ARs`, keyed by `ARInfo.ID`) the `rt.Consumer` and `rt.Provider` counters: output frames from another source, stale, malformed, watchdog expiries; `Callbacks` (`profinet.CallbackStats`): the application callbacks running and those abandoned by an AR's abort, by their request's deadline or by `Close`; and `Busy`: the RPC requests refused at once because every reservation for application code (6 of the 8 RPC workers, one per source address) or its source's was taken |
| `controller.Device` | `Stats()` | `Connects`, `Aborts`, `Alarms`, and the `Provider`, `Consumer` and `Cycle` stats of the current AR |
| `controller.Controller` | `Callbacks()` | the `OnState`, `OnAlarm` and `Metrics` calls of its devices that run, and those `Close` abandoned |
| `netstack.Stack` | `Stats()` | `ReceivedIP`, `SentIP`, `BadChecksum`, `Fragments`, `NoSocket`, `Overflow`, `ARPRequests`, `ARPReplys` |
| `l2/bridge.Bridge` | `Stats(port)` | `Received`, `Sent`, `Local` (delivered to the device), `Forwarded`, `Dropped` (blocked, boundary, full queue), `SendErrs` |
| `mrp.Entity` | `Status()` | role and acting role, state, ring open, blocked ports, `Transitions`, `TestsSent`, `TestsReceived`, `TopologyChanges`, `LinkChanges`, `Forwarded`, `Malformed` (`device.Device.MRPStatus()` on a device) |
| `snmp.Agent` | `Stats()` | the snmp group counters (`InPkts`, `OutPkts`, `InBadVersions`, `InBadCommunityNames`, `InASNParseErrs`, requests by type, `OutTooBigs`, `OutNoSuchNames`, `OutGetResponses`) and `SilentDrops`, `UnsupportedPDUs`, `RateLimited`, `Disabled` (datagrams dropped while a controller disabled the agent with CIMSNMPAdjust) |
| `vnet.Endpoint` | `Stats()` | `Sent`, `Received`, `Dropped`, `Duplicated`, `Corrupted`, `Reordered` (injected faults), `Overflow`, `LinkDrops` |

## Events

- `dcp.Policy.Audit` receives an event for every DCP Set block a device
  applied, refused or rate-limited (its requester, block and outcome).
- `controller.DeviceConfig.OnState(from, to, err)` reports every transition
  of a device's lifecycle with the error of a failure;
  `OnAlarm(AlarmEvent)` every alarm received, before the controller
  acknowledges it.
- `device.Handler.StateChanged(ar, from, to)` reports every AR transition on
  the device, `AlarmAck` every acknowledgement, `NameChanged`, `IPChanged`,
  `Signal` and `ResetToFactory` the DCP requests.
- `controller.Device.AR()` and `device.Device.ARs()` describe the current
  ARs; `controller.Device.ModuleDiff()` the differences the device reported.

## Security-relevant facts

The facts an application needs for audit records and detection, as typed
values (policy 1.7, OBS-R02). Every one is opt-in and called synchronously
on the goroutine that observed it, which waits while it runs, so it keeps
order and needs no queue; it must return at once. One that panics or calls
`runtime.Goexit` changes nothing. The library keeps no queue of its own:
an application that forwards facts elsewhere owns that queue and what it
drops.

| Fact | Where | Key | Stage it names |
|---|---|---|---|
| A decision of `device.Config.Authorize` | `device.Config.Events`, `EventDecided` (`Op`, `Err` nil when allowed, `Status` of a refusal) | `ARID` (= `ARInfo.ID`) and `ARUUID`, the record's address; for a Connect, `Source` and the claimed `ARUUID` (the AR does not exist yet) | decided. Whether the operation then took effect is another fact: `Handler.StateChanged` for an AR, `Metrics.OnRecord` for a record |
| A Connect refused, for any reason (malformed, `MaxARs`, a decision, a state conflict) | `device.Config.Events`, `EventConnectRefused` (`Status`, `Err`) | `Source`, the claimed `ARUUID` | answer built; whether the controller received it is not known |
| An AR admitted, re-parameterized and closed with its reason | `device.Handler.StateChanged` (`ARInfo.CloseReason`: the abort reason, 0 after a release) | `ARInfo.ID`, which the device never reuses; `ARInfo.UUID` is reused by a rerun | the transition the device made |
| A DCP Set block applied, refused, denied by `Policy.Authorize`, refused read-only, refused while an AR set RejectDCPsetRequests (`AuditRejectedByAR`); a source rate-limited; an unsupported request | `dcp.Policy.Audit`, `AuditEvent.Outcome` | the claimed source MAC address | applied means the station returned success; refused and denied mean the answer built |
| A request a controller or `RecordClient` may not send (`controller.Allowlist`): a Connect, Read, ReadImplicit, Write, Control, DCP Set | `Allowlist.Refused`, `controller.Refusal` (`Op`, `Record`, `Block`, `Err`) | `Station` (the controller's device), `Addr`, `AR`, `MAC` for a DCP Set | refused before sending: the device saw nothing |
| A DCP Set a requester may not send (`dcp.SetAllowlist`) | `SetAllowlist.Refused`, `dcp.SetRefusal` (`Block`, `Qualifier`, `Err`) | `Dst` | refused before sending |
| An `rpc.Handler` that panicked or called `runtime.Goexit` | `rpc.Server.Stats().HandlerFailures` and the entry `rpc: handler failed` | none: an aggregate counter | answered with a FAULT |
| Input that breaks framing or sequence; limits reached | the counters above (`Malformed`, `WrongSource`, `Stale`, `Unknown`, `Busy`, `RateLimited`, `Overflow`) | none: aggregate counters | counted when dropped |

Keys: `ARInfo.ID` numbers the ARs of a device from 1 and is never reused
while the device runs; it is the key to join a decision, the transitions of
its AR and its counters. None of these identifiers, nor a station name or
an address, belongs in a metric label.

Not reported: the answer written to the network and its receipt by the
peer (the RPC server writes the answer after the device built it); a
Release is visible only as the transition to Closed with reason 0. On the
cyclic path nothing is called: anomalies are counted per AR and read with
`Device.Stats`, which costs the cyclic goroutines nothing more.

## Captures

`pcap.NewWriter` writes frames in pcap format; wrap a `l2.Port` to record
what a component sends and receives (the interop suite and profinetctl's
`--pcap` do), and open the file with Wireshark, whose PROFINET dissectors
decode DCP, RT, alarms and the PNIO blocks.
