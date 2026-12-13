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

## Source reading order and core concepts

Read `cachegrid/models.py` for accepted inputs, `store.py` for expiry and memory accounting, `routing.py` for owner selection, `api.py` for node HTTP behavior, `client.py` for routing and deadlines, and `__main__.py` for process startup. Then connect `scripts/demo.py` to the relevant files under `tests/`.

A cache keeps replaceable copies of values; losing a node can lose its copies. TTL is the lifetime of one stored value. LRU removes the least recently used entry when the configured budget is exhausted. Rendezvous hashing scores each key against each member and chooses the highest score; changing membership can therefore change ownership. Stable routing does not copy old values to a new owner. This implementation measures encoded entry bytes, not the Python process's total memory.

## Interview questions

1. Why use a monotonic clock for TTL, and why must an entry expire exactly at its deadline?
2. How does rendezvous hashing limit remapping, and what does it fail to guarantee about data availability?
3. Why can a cold node rejoin change a lookup from a hit to a miss?
4. What makes an absolute operation deadline different from an inactivity timeout?
5. Why is a timed-out write's outcome ambiguous, and how can repeating it affect TTL?

Answer in your own words and cite a source path and a test or captured observation for each answer. These are pending learning activities.

## Reserved independent challenge — not implemented

Add bounded replicated reads and writes with documented consistency and partial-failure behavior. Before coding, choose the replication factor, success rule, stale-read policy, write conflict semantics, membership-change policy and resource budgets. Write tests for partial replica failure and recovery. Do not silently substitute values when the chosen consistency rule cannot be met.

This challenge has intentionally not been solved in the base code. Its design and implementation must be performed independently by the learner. No learning-completion or challenge-completion flag should be set until that work is reviewed and verified.

## Evidence to collect later

Retain the learner's explanation, an independent commit, meaningful tests and the reviewed behavior change. Until those exist, documentation review, personal walkthrough and independent practice remain pending; publication alone supports **Implemented**, not **Completed**.
