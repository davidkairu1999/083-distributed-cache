# Learning guide

All personal learning checkpoints remain pending. Automated implementation and demonstration results do not establish that the learner has reviewed, understood or independently changed this project.

## Review and walkthrough

1. Pending documentation review: read the README and architecture, then explain why stable ownership does not imply durable data.
2. Pending code walkthrough: trace a put through `CacheRouter`, rendezvous selection, the HTTP schema and `CacheStore`; identify every mutation and lock boundary.
3. Pending TTL review: explain the exact expiration boundary, lazy purging, monotonic clocks and ceiling-millisecond responses.
4. Pending memory review: calculate encoded byte costs for ASCII, accented text and an empty value; distinguish accounted bytes from RSS.
5. Pending failure review: predict outcomes for a stopped owner, explicit removal, a replacement-owner write and cold rejoin before running the demo.

## Exercises before independent implementation

Use the deterministic unit clock to inspect a value one nanosecond before expiration and exactly at expiration. Explain why both results are correct. Draw the LRU order after two writes, a read of the older value and a third write. Confirm that reading stats does not alter the answer.

For a set of synthetic keys, calculate ownership with three nodes and after removing one. Identify which mappings are allowed to change. Then explain why a miss under reduced membership does not prove the key never existed in the cluster.

Inspect a slow-drip protocol test. Compare the overall deadline with a per-read inactivity timeout. Explain why retrying a timed-out put can change its expiration even when its value is unchanged.

## Reserved independent challenge — not implemented

Add bounded replicated reads and writes with documented consistency and partial-failure behavior. Before coding, choose the replication factor, success rule, stale-read policy, write conflict semantics, membership-change policy and resource budgets. Write tests for partial replica failure and recovery. Do not silently substitute values when the chosen consistency rule cannot be met.

This challenge has intentionally not been solved in the base code. Its design and implementation must be performed independently by the learner. No learning-completion or challenge-completion flag should be set until that work is reviewed and verified.

## Evidence to collect later

Retain the learner's explanation, an independent commit, meaningful tests and the reviewed behavior change. Until those exist, documentation review, personal walkthrough and independent practice remain pending; publication alone supports **Implemented**, not **Completed**.
