# SPEC-005 - Integration, Validation & Demo

## 1. Objective & Scope

Prove the complete RetailSync flow with automated scenarios, measurable latency, and a safe,
repeatable demo lifecycle. No synthetic result may be reported as an observed streaming result.

## 2. Functional Requirements

Validate completed sale, low-stock transition, loyalty award, and partial return from UI/API
through source commit, CDC, replica, Flink, serving storage, and UI visibility. Provide commands
to provision, deploy, seed, run scenarios, inspect state, and safely clean up.

## 3. Technical Design

Use deterministic test fixtures and correlation IDs. Poll eventual outputs with bounded timeouts
while validating source commits synchronously. Capture timestamps at source commit, Kafka record,
Flink output, and serving visibility; report missing measurements as `not measured`.

## 4. Data Contracts

Each scenario records input IDs, expected source state, expected replica/derived state, timeout,
and observed timestamps. Metrics are CDC latency, replica convergence, Flink latency, end-to-end
visibility, throughput, and correctness counts.

## 5. Implementation Tasks

- [x] Add unit, database integration, connector, Flink, and UI/API suites.
- [x] Add duplicate-event, concurrent-sale, connector-restart, and Flink-recovery cases.
- [x] Script the four end-to-end demo scenarios and evidence collection.
- [x] Test idempotent provision/deploy and safe cleanup/dry-run behavior.
- [x] Document actual commands and measured results in the main README.

## 6. Acceptance Criteria & Tests

All four scenarios pass against real services; source/replica correctness is verified; restart and
duplicate tests preserve results; UI uses real backend data; cleanup reports remaining resources;
and every performance number is traceable to captured timestamps.

## 7. Dependencies & Constraints

Depends on SPEC-001 through SPEC-004. CI may split fast and infrastructure suites, but the release
demo requires the full stack. Tests must not delete unrelated containers, volumes, topics, or cloud
resources.

## 8. Status & Open Decisions

**Status:** Implemented; live acceptance pending. The offline suites pass. Acceptance criteria
requiring real services (four scenarios, restart/duplicate cases, measured numbers) are met only
once `scripts/demo.sh run` and the live pytest suites have passed against the full stack; the
README's measured-results section stays `not measured` until then. Define acceptable local
timeout/latency envelopes only after baseline runs; they must not be invented in advance.
