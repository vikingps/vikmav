# vikmav

vikmav is an embeddable Rust library for planning reads from external APIs. An application asks for a typed result, such as the full advisory records for a set of package versions. A provider describes the available reads and what each can establish. The planner chooses a combination, executes it asynchronously, and uses what it learns to plan the next reads. Every successful answer includes the operations performed, their estimated costs, and the observed request and body counts.

Two public providers ship with the library. OSV can discover matches for many packages in one call and return the same full advisory through several routes. PyPI can return a file inventory for one release or for an entire project. These present different choices to the same planner.

## Embed it

Add vikmav as a Cargo path dependency. The application needs a Tokio runtime. From an adjacent project, use `cargo add vikmav --path ../vikmav` and `cargo add tokio --features rt,macros`.

```rust,no_run
use std::{sync::Arc, time::Duration};
use vikmav::{io::Http, Limits, Policy, Session};
use vikmav::providers::osv::{Osv, Package, Projection, Query};

# async fn lookup() -> Result<(), vikmav::Error> {
let session = Session::new(Osv, Arc::new(Http::new()?), Limits::default())?;
let query = Query {
    packages: [
        Package::new("Go", "golang.org/x/text", "v0.3.7"),
        Package::new("Go", "golang.org/x/net", "v0.37.0"),
    ].into(),
    projection: Projection::Full,
};
let policy = Policy { timeout: Duration::from_secs(10), ..Policy::default() };
let answer = session.execute(&query, policy).await?;
for (package, ids) in &answer.value.matches {
    println!("{} @ {} has {} matches", package.name, package.version, ids.len());
}
println!("Retrieved {} unique records", answer.value.documents.len());
for step in &answer.explain.steps {
    println!("{} used {} HTTP requests", step.operation, step.io.requests);
}
# Ok(())
# }
```

Run either complete example with `cargo run --example osv` or `cargo run --example pypi`. These commands read public metadata. All Cargo tests use local data and scripted transports. The core library requires no API credentials, local mirror, database or daemon.

## What is planned

| Component | Contract |
|---|---|
| Logical query | Each provider defines a query and a typed answer. Its `demand` method identifies the missing facts or assembles the answer from known facts. |
| Candidate operations | `Provider::paths` offers operations with explicit coverage and an estimate of requests, response body bytes and optional metered units. An estimate includes bytes for data that will be read again. |
| Selection | `planner::select` minimizes a weighted additive estimate on small frontiers with at most 12 facts and 128 eligible candidates. Larger frontiers use deterministic greedy cost per newly covered fact. An uncovered fact fails planning. |
| Execution | `Session::execute` runs each selected phase with bounded concurrency. It plans again after discovery, cache hits, or a provider reporting that a route cannot establish its promised result. |
| Sharing | A query assembles repeated facts once. Concurrent queries in the same session can share an identical in-flight operation. The session can reuse eligible parsed facts and conditional GET bodies between calls. Independent concurrent queries are planned individually. |
| Explanation | Each executed step records its phase, alternative count, selected algorithm, predicted cost, actual I/O and coalescing. `planning_us` covers candidate generation, cost lookup and selection. `elapsed_us` includes logical assembly and cache publication. Stage costs repeat across the steps in a phase. |

The default objective gives one request the weight of 65,536 response bytes. Set `Policy.weights` to suit the application. Public OSV and PyPI expose no per-operation billing value here. Requiring a nonzero weight for unknown units makes the path ineligible. The score estimates retrieval cost. Queueing, server CPU, compression, critical-path latency and monetary savings require separate measurement. The small-frontier optimum applies to the offered operations in that phase. Large plans and changing providers can beat or miss their predictions.

## Provider contracts

**OSV.** Supply exact ecosystem, name and version triples. Choose IDs or complete provider documents. A singleton full lookup can use the package endpoint directly. Multi-package discovery uses ordered batches of at most 1,000 packages, consumes continuation tokens independently for each item, and then compares unique document GETs with full package queries. A package path that rereads cached advisories is charged for those bytes. Full package reads must match their discovered membership and revisions. A document GET must match the requested identity and revision. OSV returns different timestamp precision across endpoints, so the guard compares the shared microsecond precision. A conflicting full payload observed in the same query raises an error. Cold sizes are estimates, including 4 KiB per unknown document. The API has no cross-request snapshot token. [OSV API](https://google.github.io/osv.dev/api/) · [Batch semantics](https://google.github.io/osv.dev/post-v1-querybatch/)

**PyPI.** Supply a set of `Release::new(project, version)` values. The result for each release lists filename, SHA-256 and yanked status. A release-specific JSON read can represent a published release with no files. The project-wide alternative requests the JSON Simple API. It checks project identity, major API version, release inventory and file-to-version assignment. Unrecognized archive naming, ambiguous version aliases, an empty file selection or insufficient index metadata triggers replanning with the release-specific endpoint. Both operations consume complete response objects. Cold body estimates are configurable. Successful transfers provide session-local estimates for subsequent operations on the same route. A validator hit is counted as zero body transfer and leaves the full-transfer estimate intact. [PyPI JSON API](https://docs.pypi.org/api/json/) · [Simple Repository API](https://packaging.python.org/en/latest/specifications/simple-repository-api/)

**Another provider.** Implement `Provider` for an API with independently verifiable alternative reads. Define ordered fact keys and operation identities that include every input affecting a response. Use the supplied `io::Reader` for all pages. Return a fact only after completing the reads needed to establish it. Use `Error::UnsupportedPath` for a route that can safely be replaced by another, and a hard error for a change, failed read or malformed result. Implement `retained_bytes` to charge admitted cached payloads and optionally `cost_key` for comparable observed costs. The generic planner can also be used directly with an explicit set of requirements and candidate paths. The pure selector and the async executor are independently usable. The two adapters in `src/providers` are working examples.

## Freshness, authority and failures

- Create one session per provider configuration, tenant, credential set and permission epoch. Share that session only with callers authorized to observe the same data. On revocation, retire the session and cancel outstanding calls as required by the application. The built-in adapters access public data.
- With the default zero cache age, each query performs new reads, joins identical in-flight work or revalidates an eligible GET with the origin. An explicit positive `max_cache_age` admits previously observed facts according to their age when used. Overlap between observations allows different source times in one answer. `Consistency::AtomicSnapshot` is rejected before I/O.
- The default limits allow eight concurrent HTTP requests per session, 128 pages per operation, and 32 MiB per response. The parsed cache holds up to 2,048 entries and 16 MiB of estimated payload. The separate validator cache holds up to 4 MiB of raw bodies. These limits exclude Rust object overhead and the caller's result. Origin cache directives can shorten reuse. Unsupported `Vary` dimensions disable retention.
- A deadline includes queueing and execution. Cancellation drops the caller's pending work. A remaining caller can take over an interrupted shared read, which can issue a second request. An already transmitted request can still consume provider resources. A failed query publishes no partial answer to the parsed result cache. Completed transport revalidations and cost observations have independent lifetimes.
- Session-wide request spacing is configurable. If the weighted plan needs more estimated request starts than can fit before the deadline, the planner tries a lower-request cover and records the switch as `deadline_adjusted`. This accounts for the configured spacing. Network latency, work joined in flight and competing callers can change actual completion time. `RateLimited` carries the observed retry delay, with a one-second default for a 429 lacking a usable header. A caller can retry under its own deadline. HTTP failures, body/page limits, repeated page tokens, missing promised facts and detected mutations are explicit errors. A hard error returns a typed error. Detailed step traces currently accompany successful queries.

## Verify

```bash
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo fmt --check
cargo doc --locked --no-deps
```

For the benchmark workloads, independent oracles, raw measurements, comparison with native clients, and instructions for repeating the HTTP and Beam experiments, see [the benchmark report](bench/README.md). The validation archive is a separate input. Building or embedding the library only requires the crate.

Apache License 2.0. The license text is included in the crate.
