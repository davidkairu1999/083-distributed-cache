# Verification

## Focused source verification

The focused suite was actually run on macOS with Python 3.12.2 using the hash-locked project environment:

```sh
.venv/bin/pytest tests -q --tb=short --basetemp=.scratch/pytest-core \
  --cov=cachegrid --cov-branch --cov-report=term-missing
.venv/bin/ruff check cachegrid tests
.venv/bin/ruff format --check cachegrid tests
```

The earlier focused result was **148 passed** in **2.11 seconds** with coverage enabled. The coverage report showed **94% combined statement/branch coverage**. Ruff passed. A dependency warning notes Starlette's planned move away from its HTTPX-based TestClient; tests use the pinned supported interfaces and the actual demonstration uses real HTTP clients.

The focused suite covers exact TTL expiry, empty values, UTF-8 accounting, LRU and replacement ordering, count/byte pressure, atomic oversized-put rejection, expiration before eviction, concurrent snapshots, bounded schemas and inputs, frozen routing vectors, hash ties, membership removal/rejoin mapping, manifest file guards, HTTP status/error behavior, operation-specific error validation, statistics conservation, strict JSON, slow-drip deadlines, cancellation, and inherited socket ownership. HTTP TestClient/ASGI and deterministic protocol streams are labeled software verification; they do not establish separate-process distribution.

## Genuine runtime and installed-package verification

The release verification ran `scripts/demo.py` with three actual independent local node processes. It records process identities, HTTP observations, scenario checks, failure/rejoin behavior and cleanup in `evidence/runtime.json`, alongside its printed receipt. Direct and installed executions remain separate evidence.

`scripts/verify_wheel.py` checks the wheel and source archive, installs the wheel with locked runtime dependencies in a fresh project-owned temporary environment, verifies the import origin, runs CLI help and executes the same demonstration from outside the source tree with isolated Python imports. It retains `evidence/installed-wheel.json` and `evidence/installed-runtime.json`, preserves direct-run evidence, and verifies owned process-group and temporary-directory cleanup.

The complete local gate subsequently passed 148 tests, Ruff, dependency consistency, a 53-distribution Python audit with zero known findings, both distribution builds, and a clean installed-package demonstration. All nine actual three-node scenarios passed directly in 3.15743 seconds and from the installed wheel in 3.022507 seconds. Both runs verified owned cleanup. Hosted CI and exact published source verification are recorded separately in the batch checkpoint; no unit-test result is used as a substitute for them.

## Observed genuine scenarios

The real runtime demonstrated values distributed across all three independently identified processes; stable pure routing; expiration under the real monotonic clock; LRU and byte-pressure eviction; oversized rejection preserving a live value; a stopped owner's explicit unavailability; unaffected-node operation; removal-only remapping; and a restarted cold node with a new generation ID. Rejoin returned a cold-node miss while the orphaned replacement-owner copy remained directly observable; the router did not retrieve it by hidden fallback. Failure paths retain partial evidence and still clean up owned resources.

No throughput, distributed consistency, replicated availability or durable-cache claim is made. Elapsed times in receipts are observations on the stated environment, not performance benchmarks.

## Recorded authoring verification — 2026-12-12 (America/New_York)

The full quality runner passed Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel real runtime demonstration.

- Tests: 148 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 537/557 (96.41%).
- Branches: 131/150 (87.33%).
- Combined coverage: 94.48%.
- Dependency audit: 53 distributions, 0 known findings at audit time.
- Direct actual runtime: PASS; 9 named scenario checks, reported separately from pytest cases.
- Clean installed wheel: real network/process demonstration passed from outside the source tree; temporary environment removed.
- Scoped cleanup: every recorded direct and installed-runtime cleanup condition passed.

Measurements: [quality.json](quality.json), [direct runtime](runtime.json), [installed runtime](installed-runtime.json), and [captured demonstration](demo.txt). The two runtime executions are repeated verification, not distinct feature or test-case counts. Their timings are measurements of a tiny synthetic demonstration, not throughput or scalability benchmarks.

This authoring evidence is distinct from Linux GitHub Actions. The batch release checkpoint records the matching published SHA and successful CI run. Source fingerprints cover program, tests, runtime scripts and dependency/CI configuration; report sealing happens afterward. The authoring archive hash describes the archive built during that gate, before these measured reports were sealed. CI builds the published documentation too. Dependency audit coverage does not constitute a complete native-library or infrastructure security assessment. Personal documentation review, code walkthrough and independent practice remain pending.
