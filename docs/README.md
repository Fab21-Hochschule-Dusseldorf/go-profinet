# Guides

| Guide | Contents |
|-------|----------|
| [FEATURE-STATUS.md](FEATURE-STATUS.md) | **the support, feature and interop matrix**: versions, platforms, features by role, results against each independent implementation |
| [CONTROLLER.md](CONTROLLER.md) | the IO-Controller: setup, devices, lifecycle, process data, records, engineering access |
| [DEVICE.md](DEVICE.md) | the IO-Device: model, handler, process data, alarms, ARs |
| [DCP.md](DCP.md) | discovery and configuration: Identify, Get, Set, Signal, reset |
| [LLDP.md](LLDP.md) | the LLDP agent and the neighbor table |
| [RPC.md](RPC.md) | connectionless DCE/RPC and the PNIO calls on it |
| [CYCLIC.md](CYCLIC.md) | cyclic data: frames, layout, timing parameters, measured timing |
| [DIAGNOSTICS.md](DIAGNOSTICS.md) | diagnosis, I&M, identification and topology records |
| [GSDML.md](GSDML.md) | reading, validating and writing GSDML; models |
| [PI-MEMBERSHIP.md](PI-MEMBERSHIP.md) | what is missing or degraded without PROFIBUS & PROFINET International membership |
| [CODEGEN.md](CODEGEN.md) | how the GSDML types are generated from the catalog |
| [upgrading.md](upgrading.md) | what an application changes for a release with breaking changes |
| [TESTING.md](TESTING.md) | test tiers, the virtual network, writing tests |
| [COVERAGE.md](COVERAGE.md) | coverage per package |
| [BENCHMARKS.md](BENCHMARKS.md) | measured performance |
| [research/GSDML.md](research/GSDML.md), [research/STACKS.md](research/STACKS.md) | the research behind the GSDML decision and the choice of reference implementations |
| [research/NEXT-PROGRAM-REPORT.md](research/NEXT-PROGRAM-REPORT.md), [research/FEATURE-COMPLETION-REPORT.md](research/FEATURE-COMPLETION-REPORT.md) | the latest and the previous development round: outcome, evidence, blockers, roadmap |
| [research/INDEPENDENT-CONTROLLER.md](research/INDEPENDENT-CONTROLLER.md), [research/GSDML-TOOLS.md](research/GSDML-TOOLS.md) | a second IO-Controller (CODESYS, a manual recipe); engineering-tool imports of the GSDML fixtures |
| [research/PNET-V2-GAP-REPORT.md](research/PNET-V2-GAP-REPORT.md), [research/PNET-V2-MRP.md](research/PNET-V2-MRP.md), [research/PNET-V2-DESIGN.md](research/PNET-V2-DESIGN.md) | go-profinet against rt-labs p-net v2.0.0: the gap report and issue audit, the MRP check and timer findings, and a ranked design of the features p-net v2.0.0 has and go-profinet does not |
| [research/SOFTWARE-ONLY-ROADMAP.md](research/SOFTWARE-ONLY-ROADMAP.md) | what can be built without PI membership or hardware, per feature with its evidence, priority and acceptance criteria; the evidence files `research/EVIDENCE-*.md` |

The reference documents are in the repository root:
[API.md](../API.md), [ARCHITECTURE.md](../ARCHITECTURE.md),
[INTEROPERABILITY.md](../INTEROPERABILITY.md), [ERRORS.md](../ERRORS.md),
[OBSERVABILITY.md](../OBSERVABILITY.md), [SECURITY.md](../SECURITY.md),
[LIMITATIONS.md](../LIMITATIONS.md), [CONTRIBUTING.md](../CONTRIBUTING.md),
[RELEASE.md](../RELEASE.md).
