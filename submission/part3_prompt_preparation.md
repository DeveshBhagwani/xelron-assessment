# Part 3: Prompt Preparation

Chosen PR: [`aio-libs/aiokafka` #193 - Added `seek_to_beginning` and `seek_to_end` API](https://github.com/aio-libs/aiokafka/pull/193)

## 3.1.1 Repository Context

[`aio-libs/aiokafka`](https://github.com/aio-libs/aiokafka) is a Python asyncio client for Apache Kafka. Its intended users are Python developers building asynchronous services that produce to or consume from Kafka topics without blocking the event loop. Typical callers include backend service teams, stream-processing jobs, event-driven workers, and applications that need Kafka integration while staying inside Python's `asyncio` concurrency model. The repository provides high-level public APIs such as `AIOKafkaProducer` and `AIOKafkaConsumer`, while internally managing Kafka protocol requests, broker metadata, record parsing, fetch loops, producer batching, group coordination, partition assignment, and offset state.

The technical ecosystem is Python-first, with current package metadata defining Python 3.10+ support and dependencies such as `async-timeout`, `packaging`, and `typing_extensions`. Performance-sensitive record handling is supported by Cython extensions, while optional extras add compression and authentication support. Tests are largely pytest-based and include integration-style scenarios that exercise Kafka brokers through Docker, because many behaviors depend on broker metadata, topic partitions, commits, and fetch responses.

Architecturally, the consumer side is split across the public consumer facade, subscription state, a fetcher that updates positions and retrieves records, and coordinator classes that manage group membership or no-group assignment behavior. That separation is important because offset movement is not only a local variable change; it interacts with assignment readiness, broker metadata, and the next fetch cycle. This PR sits directly in that consumer-offset domain. It should preserve the asynchronous coroutine style and reuse existing subscription/fetcher/coordinator machinery instead of introducing a separate offset-management subsystem.

## 3.1.2 Pull Request Description

PR #193 introduces two public `AIOKafkaConsumer` methods: `seek_to_beginning(*partitions)` and `seek_to_end(*partitions)`. The new methods allow callers to reposition a consumer to the earliest or latest available offsets for either specific assigned partitions or, when no arguments are supplied, every currently assigned partition. Before this change, users had lower-level `seek(partition, offset)` support and `seek_to_committed()`, but no convenient API for rewinding to the beginning of a topic partition or skipping to the current end before waiting for new records. That made common Kafka workflows more error-prone, especially backfills, replay jobs, and tailing consumers that want to ignore historical records.

The implementation uses Kafka's existing offset-reset concepts. It imports `OffsetResetStrategy`, marks the relevant assigned partitions for `EARLIEST` or `LATEST` reset through subscription state, and then asks the fetcher to update fetch positions. The PR also standardizes validation for seek-like methods. Non-`TopicPartition` arguments raise `TypeError`, and valid `TopicPartition` objects that are not currently assigned raise `IllegalStateError`. `seek_to_committed()` is updated to follow the same validation approach rather than relying on assertion checks for unassigned partitions.

The motivation is both usability and correctness. Users get explicit rewind/tail APIs that match common Kafka workflows, while invalid input and assignment-state errors become clearer and more testable. The change should preserve the existing `seek()` API for callers that know the exact numeric offset, but it should provide a higher-level alternative for callers that want Kafka's current earliest or latest position. It also needs to work with both grouped and manually assigned consumers, because assignment readiness determines whether a partition can safely be repositioned.

## 3.1.3 Acceptance Criteria

✓ When `await consumer.seek_to_beginning()` is called with no partition arguments, the consumer should reset all currently assigned partitions to the earliest available offsets before the next fetch.

✓ When `await consumer.seek_to_beginning(tp)` is called with an assigned `TopicPartition`, the next consumed record from that partition should be the earliest available record.

✓ When `await consumer.seek_to_end()` is called, the consumer should move assigned partitions to the latest available offsets and should wait for newly produced messages rather than replaying existing records.

✓ When `await consumer.seek_to_end(tp)` is called for one assigned partition, only that partition should be repositioned.

✓ If any supplied argument is not a `TopicPartition`, `seek_to_beginning()`, `seek_to_end()`, and `seek_to_committed()` should raise `TypeError`.

✓ If a supplied `TopicPartition` is valid but not currently assigned to the consumer, all three seek-like methods should raise `IllegalStateError`.

✓ The implementation should ensure partition assignment is active before seek-like operations, using the coordinator for grouped consumers and a no-op readiness path for no-group consumers.

✓ Existing `seek(partition, offset)` behavior and existing fetch/update mechanisms should remain backward compatible.

✓ Tests should cover beginning seek, end seek, unassigned partition handling, invalid type handling, and both implicit-all-partitions and explicit-partition usage.

## 3.1.4 Edge Cases

- Invalid input: callers may pass integers, strings, `None`, or mixed argument lists instead of `TopicPartition` instances. The new APIs should reject these consistently with `TypeError`.
- Unassigned partition: a `TopicPartition` may exist in Kafka metadata but not be assigned to this consumer. The methods should raise `IllegalStateError` rather than silently changing state.
- Assignment timing: grouped consumers may need to join or rejoin before partitions are available. The implementation should call an assignment-readiness hook before validating the effective partition set.
- No assigned partitions: if no partitions are supplied and the consumer has no assignment, the behavior should remain explicit and test-covered rather than silently succeeding.
- Fetch position consistency: after setting an earliest/latest reset strategy, the fetcher must update positions before subsequent `getone()` or `getmany()` calls observe the new position.

## 3.1.5 Initial Prompt

Implement the behavior from `aio-libs/aiokafka` PR #193 in the consumer offset-management code. This repository is an asyncio-based Kafka client, so preserve the existing coroutine style and reuse the current consumer, subscription, fetcher, and coordinator abstractions. Do not introduce a parallel offset-management subsystem.

Add two public methods to `AIOKafkaConsumer`: `seek_to_beginning(*partitions)` and `seek_to_end(*partitions)`. Each method should accept zero or more `TopicPartition` arguments. With no arguments, operate on every currently assigned partition. With explicit arguments, operate only on those partitions. Validate all supplied arguments before changing fetch state. If any argument is not a `TopicPartition`, raise `TypeError`. If any supplied partition is not assigned to the consumer, raise `IllegalStateError`.

Use the existing subscription-state reset mechanism to request the correct offset reset: `OffsetResetStrategy.EARLIEST` for `seek_to_beginning()` and `OffsetResetStrategy.LATEST` for `seek_to_end()`. After marking partitions for reset, call the existing fetcher position-update path so the next fetch observes the new offsets. The implementation should also update `seek_to_committed()` so it follows the same type and unassigned-partition validation behavior instead of relying on assertions for unassigned partitions.

Before seek-like operations inspect assignment state, ensure partition assignment is ready. Add a coordinator-level hook if needed: grouped consumers should ensure the active group assignment is available, while no-group consumers can return immediately when assignment is already locally managed. Preserve backward compatibility for existing `seek(partition, offset)` behavior and do not alter public producer APIs.

Add tests matching the acceptance criteria: seeking to the beginning replays the first available record, seeking to the end skips existing records and waits for newly produced messages, explicit partition arguments work, invalid argument types raise `TypeError`, and unassigned partitions raise `IllegalStateError` for `seek_to_beginning()`, `seek_to_end()`, and `seek_to_committed()`. Prefer focused consumer integration tests that follow the existing test style, and adjust any timing-sensitive tests only when required for stability.

Follow the repository's existing coding standards: keep public docstrings consistent with nearby consumer methods, use the project's existing exception classes, and avoid broad refactors outside the files needed for this behavior. If test fixtures require broker interaction, keep the tests deterministic by producing known messages, checking positions after seeks, and cleaning up consumers and producers using the existing cleanup helpers. The final implementation should be small, readable, and backward compatible except for the intentional stricter validation of invalid seek-like arguments.
