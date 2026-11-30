# Validating vikmav

The question is whether an embedded planner can return the exact requested data at a lower cost than an application using the provider well. The strongest controls are the simple package rule on OSV, the release endpoint on PyPI, Apache Beam with the same domain knowledge, and an already populated local mirror.

## Reproduce the measurements

Start from the crate root. The input is the existing read-only validation archive. It includes the public manifests, captured responses, a pinned Linux x86-64 OSV-Scanner 2.7.1 binary, the frozen Go database and the archived Python Beam environment. Building the Rust library or running its tests has no dependency on the archive. The benchmark itself requires it. The optional live run makes public metadata requests to OSV and PyPI. It needs no account or paid APIs.

```bash
archive=/home/vikas/Projects/vikmav/validation
out=$(mktemp -d)
cargo build --release --locked --example validation_driver
python3 bench/compare.py "$archive" --output "$out/loopback.json"
python3 bench/compare.py "$archive" --output "$out/with-live.json" --live
python3 bench/beam.py "$archive" "$out/beam.json"
PROPTEST_CASES=1024 cargo test --locked
```

The comparison script verifies the archive's SHA-256 manifest before reading the inputs, rejects output in the input archive, and requires a new output file. It creates a temporary loopback HTTP server and uses release-mode Rust binaries. Python 3.12+ on Linux supports the measurement harness. The separate Beam runner uses the archived Python environment with Beam 2.70.0. Its dependency lock and setup instructions are in the archive's `REPRODUCE.md`.

## Workloads and independent correctness

- Six tagged Go manifests supply 1,195 input entries and 814 distinct package versions when pooled. Nine builds of one Syft release supply 305 distinct keys. The full union across the archived inputs has 1,206 keys and 178 distinct OSV documents.
- The Rust client uses the production transport, serializers, parser, planner and executor. The benchmark rewrites only the origin to loopback. The server returns captured native response objects. The expected membership comes from an independently executed, unmodified offline OSV-Scanner. Expected complete documents are loaded separately from the Go database ZIP.
- The PyPI workload covers 13 pinned releases across CacheControl, certifi and distlib from six pip vendoring manifests. The oracle builds each release's sorted filename, SHA-256 and yanked records directly from the archived release-specific JSON. Every field is compared with the Rust client output from either route.
- The loopback harness fails on any missing or extra package, advisory, document field or release file. It also cross-checks the client's request count and response body bytes against the server's independent log. The live probe records equality with the frozen oracle. A legitimate subsequent upstream change can make a future live probe differ.
- The exact planner is separately checked against exhaustive enumeration of operation subsets on generated small instances. The fixed six-document counterexample has a two-operation optimum and a three-operation greedy solution. Independent tests also exercise changed documents, incomplete batches, continuation loops, empty intermediate pages, unsupported snapshots, cache admission and expiry, permission-scope separation, cancellation, shared rate limiting and PyPI fallback.

## Comparison boundaries

Each Rust cold trial starts a new process. Frozen runs use five randomized blocks with seed 1729 and three concurrent HTTP slots in each mode. The timed query includes candidate construction, execution, parsing, logical assembly and publishing cacheable facts. CPU and peak RSS use a separate Linux process monitor and cover the whole child, including startup and result serialization. Mathematical throughput is distinct input keys divided by query elapsed time. The fixture and monitor are outside the Rust CPU and RSS totals. Warm-stage process CPU and peak RSS include both stages together.

HTTP counts are attempted logical transmissions through the transport. The local server confirms them in successful measured trials. Body bytes exclude headers and TLS overhead. The default Rust client requests identity encoding. The archive also contains separately measured compressed PyPI transfer sizes. Compression can change the preferred route. Measured requests and bytes are observable resources. Provider-side billing, server CPU and fleet utilization are unknown.

The Rust baselines share the same networking, parsers and answer semantics. The per-ID baseline issues a native discovery batch and reads each distinct advisory once. The simple rule walks package keys in canonical sorted order, takes a package read whenever it covers at least two outstanding documents, then fetches the remaining unique IDs. The archived rule also reports original manifest order. Different iteration orders can select different covers. The benchmark executes the selected baseline using the same engine, so CPU comparisons between Rust modes include common planning machinery. The native CLI and Beam measurements provide independent implementations.

The mirror's CLI wall time includes startup, manifest extraction and output. The live Rust query clock excludes process startup and final output. The standalone Rust process clock includes both. The embedded, warm SQLite measurements in the historical study exclude initial database population and matching. Beam timing includes runner setup and pipeline collection and uses the archive's latency fixture. Its request counts are comparable at the same projection. Neither Beam times nor historical Python times are direct Rust speed comparisons.

## Results from the Rust build

All **173 of 173 logical queries** across 157 driver processes matched their independent oracles, including the live probes. The table reports five-run cold loopback medians. Field equality, response sizes and request counts were stable across repeats. Times are specific to this host.

| Workload and plan | HTTP calls | Response bytes | Query ms | Planning ms | Keys/s | Process CPU ms | Peak RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| OSV pooled, unique advisory GETs | 177 | 594,846 | 87.01 | 1.81 | 9,355 | 67.18 | 17.3 |
| OSV pooled, simple package rule | 34 | 614,567 | 40.44 | 2.10 | 20,131 | 52.79 | 16.4 |
| OSV pooled, vikmav default | 34 | 595,349 | 38.49 | 1.67 | 21,150 | 50.09 | 16.4 |
| OSV CoreDNS, vikmav default | 13 | 235,744 | 15.66 | 0.50 | 11,111 | 20.95 | 12.0 |
| OSV Syft, vikmav default | 4 | 12,153 | 10.21 | 0.63 | 29,858 | 10.34 | 11.9 |
| OSV full union, vikmav default | 37 | 606,560 | 44.68 | 2.35 | 26,991 | 58.27 | 16.9 |
| PyPI, default | 3 | 140,366 | 5.74 | 0.06 | 2,266 | 5.77 | 12.0 |
| PyPI, byte objective | 13 | 80,219 | 8.15 | 0.06 | 1,595 | 6.13 | 12.0 |
| PyPI, byte objective under request spacing | 3 | 140,366 | 604.99 | 0.06 | 21 | 6.56 | 12.0 |

The simple rule and the weighted planner both reached the archived independent minimum of 34 requests for the pooled, post-discovery call-count problem, including its discovery call. On the six individual manifests, both Rust modes used 93 total calls. On the pool the weighted plan saved **19,218 response bytes** against the simple rule and transferred 503 bytes more than unique GETs. The median elapsed difference between the two 34-call plans was about 2 ms. These timings give little reason to choose between them on latency. CoreDNS even took longer with the weighted plan than with the simple rule, 15.66 vs 14.82 ms at identical counts and bytes.

A second eligible pooled read took 4.89 ms and zero HTTP requests. With PyPI set to validate on every call, a second live read took three HTTP 304s with zero response body bytes. For the explicit cost-error experiment, the byte objective began with a deliberately false one-byte estimate for a project index, with validator reuse disabled. The first read fetched three indexes and transferred 140,366 bytes. The next read used the learned sizes to select 13 release reads and transferred 80,219 bytes. Both answers matched. The default weighted objective still chose the three index reads when request weight mattered. Preserving the query contract gives callers a meaningful choice between these plans.

**A deadline changed the plan.** The byte objective normally selected 13 release reads. We imposed 300 ms between request starts and an 850 ms deadline on the same query. The 13-read plan requires at least 3.6 s to start its last request. The planner switched to three index reads and completed in a median 605 ms. All five runs returned the same file inventory within the deadline. A separate two-release regression reproduced the deadline failure before the change. This is a configured client-side constraint. No PyPI service limit is assumed.

**Fresh live and mirror controls.** The CoreDNS Rust query used 13 real requests, 234,244 response body bytes, and 2.75 s of query time (2.77 s whole process). The normal native online scanner took 2.04 s in that trial. The native offline scanner with the preloaded Go database took 1.07 s, about 1.18 s CPU and 103 MiB peak RSS. All three matched. The original independent HTTP/2 instrumentation saw one discovery request and 84 advisory GETs in an ordinary native online run. The fresh CLI timing did not instrument its HTTP. Earlier development measurements of the same live input put the Rust query at 2.68–3.12 s and the native CLI at 2.63–7.84 s. Network variation and native concurrency preclude a general latency-speedup claim. The strong local alternative avoids remote reads when its freshness is acceptable.

The frozen run uses rustc 1.99.1 on Linux x86-64. The raw JSON includes every selected operation, cost estimate, oracle verdict, stage timing, request and byte counters, client process CPU and high-water RSS, source fingerprints, archive identifier and historical comparators. The four earlier runs are retained as compressed records under `results/development/`. The first development run's RSS includes inherited parent memory and should be excluded from memory comparisons. In the final harness even the fresh measurement parent imposes a small RSS floor on Linux. [Final raw comparison](results/release.json)

## Existing controlled comparisons

The fresh Beam run used its actual FnApiRunner, Distinct, BatchElements and a join back to the original callers. On the 814-key pooled input, a fixed native batch plus unique document GETs used **177** HTTP calls, the exercised adaptive setting used **187**, and the same pipeline with provider-aware cover selection used **34**. All returned the expected results. On the Syft workload, fixed and provider-aware fixed both used **4**, adaptive used **13**. [Beam raw results](results/beam.json)

The original validation compared per-job caching, shared TTL caching plus in-flight deduplication, fixed and adaptive waiting, and planning after discovery across 588 controlled HTTP trials. On the six-project arrival wave, the strongest simple shared rule used 36 calls and greedy used 34. Both used 20 on the mixed burst. With sparse input, a four-millisecond waiting window saved zero calls and missed a median 19 of 20 deadlines. These are archived results from a different executor. This implementation shares identical operations and eligible facts within a session. It introduces no cross-caller batching window. The raw comparison file retains the archived summaries and their provenance is the original validation directory.

## Limits of the evidence

This corpus has a single ecosystem for OSV and three projects for PyPI. Frozen responses describe one historical collection. Mutation, concurrency, authorization and paging edge cases are tested with deterministic transports. Neither provider supplies transactional time travel or a cross-call snapshot. Native CLI concurrency, remote CDN behavior and the experimental HTTP encoding affect latency. Simple provider rules can tie the planner, and a suitable local mirror can avoid network work entirely. The controlled comparisons establish correctness for these inputs and demonstrate the request/byte trade-off. They do not measure customer billing savings, production tail latency, or the benefit of coordinating multiple machines.
