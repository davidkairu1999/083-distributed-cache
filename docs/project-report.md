# Project 083 report — Distributed Cache

## Delivered implementation

The independent `cachegrid` package implements bounded local TTL/LRU storage, strict HTTP node APIs, deterministic SHA-256 rendezvous routing, an immutable fixed-node membership manifest, a typed async client and CLI. The architecture supports three separate local node processes. Real multiprocess verification is performed by the release demonstration and recorded separately from unit/protocol tests.

The client reports absence, unavailability, capacity rejection and invalid protocol responses distinctly. It uses explicit membership, one selected owner and an overall request deadline. Every node reports its identity, generation, PID, capacity and counters. Accounted memory includes encoded key and value bytes, with a separate entry limit.

## Verified evidence and remaining release work

The focused source run recorded 148 passing tests and 94% combined coverage, with Ruff passing. The meaningful assertions include TTL boundary behavior, exact UTF-8 cost, eviction/replacement rules, concurrency invariants, routing stability/removal locality, strict file and JSON inputs, protocol identity and operation validation, statistics conservation, deadline cancellation and inherited descriptor ownership.

Actual direct three-node execution, installed-wheel execution, dependency auditing, hosted CI, publication, portfolio deployment and master-index synchronization belong to the parent release lifecycle. Their results must be reported from retained receipts and exact published revisions. They were not marked successful merely because focused tests passed.

## Decisions and limitations

Rendezvous hashing provides stable placement without a coordinator. Explicit membership keeps failure and remapping observable. Per-process monotonic TTLs avoid reliance on wall-clock adjustments. A locked bounded dictionary keeps local operations and stats coherent.

The cache is intentionally ephemeral and unreplicated. Membership changes do not migrate data, and rejoin can restore an owner that has no value while another node still holds an orphaned copy. A write timeout has an unknown outcome. Loopback deployment has no authentication/TLS. Accounted bytes are not total process memory. No production throughput, consensus or fault-tolerant storage claim is supported.

## Résumé evidence wording

AI-assisted implementation evidence, pending personal review: “Built a three-node local cache with deterministic rendezvous routing, bounded TTL/LRU storage, typed HTTP clients and explicit failure/rejoin behavior; verified separate-process distribution and bounded request handling.” Attach the actual release, test and runtime receipts. Do not claim replication, persistence, automatic failover or personal mastery.

## Learning status

Documentation review: pending. Personal code walkthrough: pending. Independently implemented change: pending. The reserved replicated-cache consistency challenge remains unimplemented. Use **Implemented** only after successful testing and publication; **Completed** remains unavailable until the learner's review and independent work are verified.

## Verified local release

The complete gate passed 148 tests, Ruff, dependency consistency, source/wheel builds and the clean installed-package real-network demonstration. Application-package coverage was 537/557 statements (96.41%) and 131/150 branches (87.33%). The 53-distribution Python dependency audit returned zero known findings. Nine real three-node scenario checks passed both directly and from the installed wheel, with scoped cleanup verified. These repeated executions are not added to the unique pytest-case total. Exact published-commit CI is retained separately in the batch release checkpoint.
