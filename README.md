# IVP Command Processing Service

A Spring Boot service that manages the lifecycle of **Investment Plans (IVP)**: creation, deletion, execution, and order-result tracking. The service communicates exclusively via Kafka using a CQRS / event-driven pattern — commands in, events out, no query endpoints.

>Refer [WORKFLOW_DEMONSTRATION.md](WORKFLOW_DEMONSTRATION.md) for a step-by-step guide to running the assignment example flow and verifying the system state.

```
                         ivp-commands (in)                order-commands (out)
┌─────────────┐ ──────────────────────────────► ┌──────────────────────┐ ──────────────► ┌──────────────┐
│ API Service │                                 │ IVP Command Service  │                 │ Order Domain │
└─────────────┘                                 │  Use cases + event   │ ◄────────────── └──────────────┘
                                                │  processors          │   order-events (in)
                                                │  PostgreSQL          │
                                                └──────────┬───────────┘
                                                           │ ivp-events (out)
                                                           ▼
                                                ┌──────────────────────┐
                                                │ Downstream consumers │
                                                └──────────────────────┘
```

---

## How to Build, Run, and Test

### Prerequisites


| Requirement | Version                                                                |
| ----------- | ---------------------------------------------------------------------- |
| Java        | 21+                                                                    |
| Maven       | 3.8+                                                                   |
| Docker      | Docker Desktop or Docker Engine with **Compose v2** (`docker compose`) |


### Build and test

```bash
mvn clean verify
```

This compiles the project and runs all unit and integration tests. Integration tests spin up ephemeral Kafka and PostgreSQL containers via Testcontainers — no local infrastructure is needed for testing.

### Run locally with Docker Compose

Start PostgreSQL and Kafka:

```bash
docker compose up -d
```

Wait until both services are healthy:

```bash
docker compose ps
```

Run the application with the `local` profile (uses `ddl-auto: update` to create/update the schema from JPA entities):

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=local
```

The service connects to:


| Service    | URL / port                        | Credentials                 |
| ---------- | --------------------------------- | --------------------------- |
| PostgreSQL | `localhost:5432` / database `ivp` | `ivp_user` / `ivp_password` |
| Kafka      | `localhost:9092`                  | —                           |


Kafka topics (`ivp-commands`, `order-events`, `order-commands`, `ivp-events`) are auto-created by the application on startup.

Stop infrastructure when done:

```bash
docker compose down
```

To reset the database (delete all data):

```bash
docker compose down -v
```

---

## Architecture & Design Decisions

### Java 21

Java 21 was chosen for:

- **Records** — concise, immutable DTOs for commands and events (`CreatePlanCommand`, `PlanCreatedEvent`, etc.) without boilerplate.
- **Pattern matching** — `switch` expressions with type patterns in `CommandHandler` and `OrderEventHandler` for clean polymorphic dispatch.
- **Modern ecosystem** — Spring Boot 3.4.x targets Java 17+; Java 21 is the current LTS with strong tooling support.

### PostgreSQL

The assignment offered three storage options — in-memory, H2, and PostgreSQL. Here is why the other two were ruled out:


| Option                          | Rejected because                                                                                                                                                                                                     |
| ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **In-memory (plain `HashMap`)** | No concurrent-duplicate safety without explicit locking; state lost on restart; cannot express relational constraints.                                                                                               |
| **H2 embedded**                 | Behavioural divergence from PostgreSQL (e.g. different constraint-violation semantics, DDL differences); not suitable for a service that relies on `ON CONFLICT`-style uniqueness guarantees to enforce idempotency. |
| **PostgreSQL** ✅                | Real constraint enforcement; production-grade; Testcontainers makes it frictionless — Docker is already a requirement for Kafka, so adding a PostgreSQL container costs nothing for reviewers.                       |


PostgreSQL provides:

- Unique constraint on `plans.command_id` — idempotency for `CreatePlan`.
- Unique constraint on `(plan_id, execution_date)` in `plan_executions` — idempotency for `ExecutePlan`.

### Internal architecture

IVP Command Service — internal component diagram

`CommandHandler` and `OrderEventHandler` are thin Kafka adapters. All business logic lives in the use-case and processor classes. The storage layer is accessed only from those classes — Kafka listeners never touch the repository directly.

### CQRS / event-driven

The service has **no REST query endpoints**. It:

1. Consumes commands from `ivp-commands`.
2. Consumes order lifecycle events from `order-events`.
3. Publishes domain events to `ivp-events`.
4. Publishes order commands to `order-commands`.

Read models and user-facing queries are the responsibility of downstream consumers or a separate query service.

### Aggregate design

**Plan** is the aggregate root. It owns:

- `PlanInvestment` — instruments and amounts configured on the plan.
- `PlanExecution` — one execution cycle per calendar date.
- `PlanOrder` — one order per investment per execution.

Business logic is split across focused use-case (`CreatePlanUseCase`, `DeletePlanUseCase`, `ExecutePlanUseCase`) and processor classes; Kafka listeners in `CommandHandler` and `OrderEventHandler` are thin adapters that only log and delegate.

### Layering


| Layer                                  | Responsibility                                                                             |
| -------------------------------------- | ------------------------------------------------------------------------------------------ |
| `command/handler`, `event/handler`     | Kafka consumption, logging, delegation                                                     |
| `command/validation`                   | Stateless payload validation (`CommandValidator`)                                          |
| `domain/service` — use cases           | `CreatePlanUseCase`, `DeletePlanUseCase`, `ExecutePlanUseCase` — one command, one class    |
| `domain/service` — event processing    | `OrderEventProcessor` — handles `OrderExecuted` / `OrderFailed`                            |
| `domain/service` — completion          | `ExecutionCompletionService` — promotes execution to terminal state when all orders settle |
| `domain/repository`                    | JPA persistence                                                                            |
| `command/publisher`, `event/publisher` | Kafka production                                                                           |


---

## Contract Extensions & Order Correlation

### IVP outbound event schemas

The assignment gives ownership of all `ivp-events` schemas to this service. The full field definitions are:

`**PlanCreatedEvent`** — published after successful plan creation


| Field          | Type                     | Why required                                                                                                                                                                        |
| -------------- | ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `planId`       | `UUID`                   | Stable identifier so downstream consumers (read model, notification service) can key their records off a consistent ID without relying on the command payload.                      |
| `userId`       | `UUID`                   | Downstream read models need to build per-user plan lists; carrying `userId` avoids a round-trip lookup.                                                                             |
| `name`         | `String`                 | Read model must display the plan name without joining back to the command service.                                                                                                  |
| `executionDay` | `int`                    | Downstream consumers (e.g. scheduler confirmation UI) need the configured execution day to show the plan schedule.                                                                  |
| `investments`  | `List<InvestmentDetail>` | The full instrument + amount list is needed by the read model to show the plan composition; omitting it forces a separate query into the command service, breaking CQRS separation. |
| `createdAt`    | `Instant`                | Required for event ordering, audit trails, and idempotency checks in downstream consumers that replay events.                                                                       |


`**PlanDeletedEvent`** — published after soft-delete


| Field       | Type      | Why required                                                                                               |
| ----------- | --------- | ---------------------------------------------------------------------------------------------------------- |
| `planId`    | `UUID`    | Consumers must know which plan was deleted to remove or tombstone their local projections.                 |
| `userId`    | `UUID`    | Per-user read models key on `userId`; without it a consumer cannot find and update the correct projection. |
| `deletedAt` | `Instant` | Provides a deletion timestamp for audit logs and allows consumers to order concurrent events correctly.    |


`**PlanOrderFilledEvent**` — published per filled order


| Field         | Type         | Why required                                                                                                                                                                                        |
| ------------- | ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `orderId`     | `UUID`       | Allows consumers to correlate this outcome back to the specific order that was placed; needed for per-order status tracking in the read model.                                                      |
| `planId`      | `UUID`       | Consumers projecting at the plan level (e.g. "how many of my plan's orders filled?") need the parent plan reference.                                                                                |
| `executionId` | `UUID`       | Consumers projecting per-execution state need this to group order outcomes under the correct execution cycle.                                                                                       |
| `instrument`  | `String`     | The read model displays which instrument was successfully invested; the order ID alone is not human-readable.                                                                                       |
| `amount`      | `BigDecimal` | Needed to calculate the total EUR invested in this execution without querying the command service.                                                                                                  |
| `filledAt`    | `Instant`    | Accurate fill time enables downstream reporting (e.g. NAV calculations, audit trails). Sourced from `OrderExecutedEvent.executedAt`; falls back to `Instant.now()` if not provided by Order Domain. |


`**PlanOrderRejectedEvent**` — published per failed order


| Field           | Type         | Why required                                                                                                           |
| --------------- | ------------ | ---------------------------------------------------------------------------------------------------------------------- |
| `orderId`       | `UUID`       | Same correlation requirement as `PlanOrderFilledEvent` — consumers must tie this rejection back to the original order. |
| `planId`        | `UUID`       | Required for plan-level projections and notification routing ("your AAPL order in plan X failed").                     |
| `executionId`   | `UUID`       | Required to group this rejection under the correct execution cycle when computing the final `ExecutionResult`.         |
| `instrument`    | `String`     | The user-facing notification must name the instrument that was rejected, not just an opaque UUID.                      |
| `amount`        | `BigDecimal` | Allows downstream systems to calculate how much EUR failed to invest in this execution.                                |
| `failureReason` | `String`     | Forwarded verbatim from `OrderFailedEvent.reason`; required for user-facing messages and ops investigation.            |
| `rejectedAt`    | `Instant`    | Timestamp for ordering and audit; sourced from `OrderFailedEvent.failedAt`, falls back to `Instant.now()`.             |


`**PlanExecutionCompletedEvent**` — published once all orders in an execution settle


| Field           | Type              | Why required                                                                                                                                                              |
| --------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `executionId`   | `UUID`            | Primary key of the execution cycle; consumers need this to close out their per-execution projections.                                                                     |
| `planId`        | `UUID`            | Required for consumers that listen for completion at the plan level (e.g. scheduling the next execution, notifying the user).                                             |
| `executionDate` | `LocalDate`       | Downstream systems need the date to display "your March 1 execution completed" and to prevent scheduling a duplicate execution.                                           |
| `result`        | `ExecutionResult` | `FULLY_FILLED`, `PARTIALLY_FILLED`, or `FULLY_REJECTED` — the overall outcome drives different downstream actions (retry policy, user notification severity, NAV update). |
| `completedAt`   | `Instant`         | Records when the last order settled; used for SLA monitoring, reporting, and event ordering guarantees.                                                                   |


---

### Fields added to `CreatePlan` (inbound IVP command)


| Field       | Type   | Why                                                                                                                                                                                                                                                                                                         |
| ----------- | ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `commandId` | `UUID` | Idempotency key generated by the API Service. A stable UUID per logical request allows the IVP service to detect and discard duplicate deliveries. It is stored in a unique column (`plans.command_id`) so that even concurrent consumer threads cannot create two plans from the same originating request. |


---

### Fields added to `CreateOrder`


| Field     | Type   | Why                                                                                                                                                                               |
| --------- | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `orderId` | `UUID` | Generated by IVP before publishing; echoed back by Order Domain in `OrderExecuted` / `OrderFailed`, enabling local correlation without coupling the Order Domain to IVP internals |


### Fields added to `OrderExecuted`


| Field        | Type      | Why                                                       |
| ------------ | --------- | --------------------------------------------------------- |
| `executedAt` | `Instant` | Timestamp for downstream observability and event ordering |


### Fields added to `OrderFailed`


| Field      | Type      | Why                                                       |
| ---------- | --------- | --------------------------------------------------------- |
| `failedAt` | `Instant` | Timestamp for downstream observability and event ordering |


### Negotiating changes with the Order Domain team

In a real organisation, contract changes would follow:

1. **RFC / design doc** — propose new fields with rationale (correlation, observability).
2. **ADR** — record the decision and fallback strategy.
3. **Schema registry** — register Avro/Protobuf schemas with backward-compatible evolution rules.
4. **Staged rollout** — dual-write or feature-flagged consumers during migration.

### Fallback if Order Domain cannot provide `executedAt` / `failedAt`

If the Order Domain cannot add these timestamp fields, IVP falls back to substituting `Instant.now()` at event-processing time. This is less precise — it captures when IVP processed the result, not when the order actually filled — but it still provides a usable timestamp for downstream observability. The trade-off is documented so consumers know the timestamp source may vary.

### How order correlation works

The IVP service maintains a local correlation store (`plan_orders`) so the Order Domain never needs to carry IVP-specific context. The flow is:

1. IVP generates `orderId` and persists the full context (`executionId`, `planId`, `instrument`, `amount`).
2. IVP sends `CreateOrder` with that `orderId`.
3. Order Domain echoes `orderId` in `OrderExecuted` / `OrderFailed`.
4. IVP resolves everything via `planOrderRepository.findById(orderId)`.

This is an intentional design choice — it keeps the Order Domain boundary clean and decouples IVP from any Order Domain schema changes while maintaining end-to-end traceability.

---

## Idempotency Approach

Idempotency is enforced at three layers, with PostgreSQL constraints as the ultimate safety net under concurrent consumers.

### Layer 1 — ExecutePlan (database constraint)

A unique constraint on `(plan_id, execution_date)` in `plan_executions` prevents duplicate executions for the same plan on the same date.

```
Duplicate ExecutePlan → existsByPlanIdAndExecutionDate check (fast path)
                      → OR DataIntegrityViolationException on concurrent insert (safe path)
                      → silently skipped, no duplicate orders
```

### Layer 2 — CreatePlan and DeletePlan


| Command        | Strategy                                                                                                                                             |
| -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| **CreatePlan** | `commandId` unique constraint on `plans`. Pre-check via `existsByCommandId`, with `DataIntegrityViolationException` catch for concurrent duplicates. |
| **DeletePlan** | Soft delete: if status is already `DELETED`, skip silently (no second `PlanDeleted` event).                                                          |


### Layer 3 — OrderExecuted / OrderFailed


| Event                      | Strategy                                                                                                                                               |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **OrderExecuted**          | If `PlanOrder.status != PENDING`, skip (duplicate).                                                                                                    |
| **OrderFailed**            | Same status guard.                                                                                                                                     |
| **PlanExecutionCompleted** | Only emitted when **all** orders in an execution reach a terminal state (`FILLED` or `REJECTED`), and only once (`execution.status != PENDING` guard). |


### Concurrent duplicates

PostgreSQL unique constraints plus `@Transactional` service methods guarantee atomicity even with multiple Kafka consumer threads processing the same message concurrently. The pattern is: optimistic pre-check → insert → catch constraint violation → treat as no-op.

---

## Edge Cases

### Deletion during in-flight execution

If a plan is deleted while an execution is in progress:

- **Existing orders** continue to be processed — `OrderExecuted` / `OrderFailed` events are still handled because `PlanOrder` rows exist independently of plan status.
- **New executions** are blocked — `executePlan` checks `plan.status == DELETED` and returns without creating orders.

This is intentional: cancelling in-flight financial orders requires coordination with the Order Domain (a separate `CancelOrder` command), which is out of scope for this assignment.

### Trading days

The service accepts an explicit `executionDate` on `ExecutePlan` commands. It does **not** calculate trading calendars, holidays, or month-end adjustments (e.g., execution day 31 in February). A scheduler upstream (cron job or workflow engine) is expected to resolve the correct calendar date before publishing the command.

### Invalid / malformed commands

Invalid payloads are rejected at the validation layer (`CommandValidator`) with a WARN log and **no event emitted**. Unsupported command types are logged and skipped. The service does not crash or propagate errors to callers — rejection is silent by design (fire-and-forget Kafka consumption).

### Out-of-order event delivery

Order events can arrive in any order. Each event updates a single `PlanOrder` independently. `PlanExecutionCompleted` is only emitted after **all** orders resolve, so partial out-of-order delivery is handled naturally.

If a duplicate `OrderExecuted` arrives after completion, the `status != PENDING` guard prevents re-processing.

### Failed executions — no auto-retry

Executions ending in `PARTIALLY_FILLED` or `FULLY_REJECTED` are **not automatically retried**. The IVP service reports the outcome via `PlanExecutionCompleted`; retry decisions belong to downstream systems (notification service, manual user action, or a dedicated retry policy).

Auto-retry is excluded because failure reasons vary (transient liquidity vs. permanent instrument delisting), and blind retries in a financial context could cause harm.

---

## Assumptions & Domain Decisions


| Decision                      | Rationale                                                                                                                                                                                                                          |
| ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **All amounts in EUR**        | Assignment examples use EUR; Order Domain contract has no `currency` field. A `currency` attribute would be needed on `PlanInvestment` and `CreateOrder` in a multi-currency platform, along with FX conversion at execution time. |
| **Always BUY**                | Investment plans only purchase instruments. `SELL` exists in the Order Domain for other consumers but is not used here.                                                                                                            |
| **No user existence check**   | The API Service validates authentication and authorisation before publishing to Kafka. IVP trusts inbound commands.                                                                                                                |
| **Soft delete**               | Plans are marked `DELETED`, not physically removed, preserving audit history and preventing accidental re-creation with the same `commandId`.                                                                                      |
| **Sensitive data not logged** | Logs include identifiers (`planId`, `orderId`, `executionId`, `commandId`) only — never `userId`, `name`, `amount`, or instrument details in production logs.                                                                      |


---

## Configurable Business Limits

Brokers impose operational and risk limits on plan size and frequency. These are implemented as `@ConfigurationProperties` and enforced at command processing time as a **defence-in-depth** measure (in addition to any API-layer validation):


| Property                                 | Default     | Enforced in                           |
| ---------------------------------------- | ----------- | ------------------------------------- |
| `ivp.limits.max-active-plans-per-user`   | 50          | `CreatePlanUseCase.execute`           |
| `ivp.limits.max-investments-per-plan`    | 20          | `CommandValidator.validateCreatePlan` |
| `ivp.limits.max-total-investment-amount` | 100,000 EUR | `CommandValidator.validateCreatePlan` |


```yaml
ivp:
  limits:
    max-active-plans-per-user: 50
    max-investments-per-plan: 20
    max-total-investment-amount: 100000
```

These defaults are **assumptions** — in production, confirm thresholds with Product and Risk teams and tune per environment.

---

## Kafka Topics


| Topic            | Direction | Payload types                                                                                                           |
| ---------------- | --------- | ----------------------------------------------------------------------------------------------------------------------- |
| `ivp-commands`   | Inbound   | `CreatePlanCommand`, `DeletePlanCommand`, `ExecutePlanCommand`                                                          |
| `order-events`   | Inbound   | `OrderExecutedEvent`, `OrderFailedEvent`                                                                                |
| `order-commands` | Outbound  | `CreateOrderCommand`                                                                                                    |
| `ivp-events`     | Outbound  | `PlanCreatedEvent`, `PlanDeletedEvent`, `PlanOrderFilledEvent`, `PlanOrderRejectedEvent`, `PlanExecutionCompletedEvent` |


Messages use JSON serialization with Spring Kafka type headers for polymorphic deserialization.

---

## Test Strategy

Development followed **TDD**: each use case and domain service was driven by a failing test first, then implemented until the test passed. The test suite is structured around the **testing pyramid** — the base is wide (many fast unit tests), the middle is narrow (a small number of integration tests that verify real infrastructure wiring), and the tip is minimal (a single end-to-end lifecycle test class).

```
              /\
             /  \       E2E — full cross-topic lifecycle
            / 3  \      IvpCommandServiceIntegrationTest
           /------\
          /        \    Integration — Kafka + DB wiring only
         /    7     \   CreatePlan (2), DeletePlan (3), ExecutePlan (2)
        /------------\
       /              \  Unit — pure logic, no infrastructure
      /      39        \ Mockito + plain JUnit, millisecond feedback
     /__________________\
```

### Unit tests — base of the pyramid

All branching logic, guard clauses, idempotency checks, and edge cases live at this layer. Dependencies (repositories, publishers, validators) are replaced with Mockito mocks. Tests run in milliseconds with no external infrastructure.


| Test class                       | What it covers                                                                              |
| -------------------------------- | ------------------------------------------------------------------------------------------- |
| `CommandValidatorTest`           | Every validation rule for `CreatePlan`, `DeletePlan`, and `ExecutePlan` commands            |
| `CreatePlanUseCaseTest`          | Happy path, invalid command, duplicate `commandId`, max active plans, concurrent duplicate  |
| `DeletePlanUseCaseTest`          | Happy path, invalid command, plan not found, plan already deleted                           |
| `ExecutePlanUseCaseTest`         | Happy path, invalid command, plan not found, deleted plan, duplicate, concurrent duplicate  |
| `ExecutionCompletionServiceTest` | Pending orders block completion, not found, idempotent, fully filled, fully rejected, mixed |
| `OrderEventProcessorTest`        | Order executed / failed × not found, duplicate, and pending-order happy paths               |


### Integration tests — middle of the pyramid

Integration tests cover only what unit tests cannot prove: real Kafka serialization and topic routing, actual JPA persistence, and database constraint enforcement for idempotency. Each integration test class is deliberately narrow — validation rejection paths and guard-clause branches are **not** repeated here because they are already proven at the unit layer.


| Test class                          | What it covers                                                                                            |
| ----------------------------------- | --------------------------------------------------------------------------------------------------------- |
| `CreatePlanCommandIntegrationTest`  | Happy path (Kafka → DB + event published); idempotency via real `command_id` DB constraint                |
| `DeletePlanCommandIntegrationTest`  | Soft-delete persisted; event published; idempotent on duplicate; graceful on unknown plan                 |
| `ExecutePlanCommandIntegrationTest` | `ORDER_COMMANDS` published per investment; idempotency via real `(plan_id, execution_date)` DB constraint |


### E2E test — tip of the pyramid

A single class exercises the complete cross-topic lifecycle in one flow, proving that all four Kafka topics, all use cases, and all event processors are correctly wired together end-to-end.


| Test class                         | What it covers                                                                                                  |
| ---------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `IvpCommandServiceIntegrationTest` | Full lifecycle (create → execute → order events → execution completed); deleted-plan guard; unknown order guard |


`BaseIntegrationTest` provides shared Testcontainers Kafka and PostgreSQL instances, dynamic property wiring, and helper methods for producing commands and consuming events. No local infrastructure is needed — containers start automatically when the test suite runs.

---

## What I'd Add With More Time


| Enhancement                                | Why                                                                      |
| ------------------------------------------ | ------------------------------------------------------------------------ |
| **Transactional outbox**                   | Guarantee atomicity between DB writes and Kafka publishes                |
| **Schema registry (Avro/Protobuf)**        | Contract evolution, compatibility checks, smaller payloads               |
| **Observability**                          | Micrometer metrics, distributed tracing (OpenTelemetry)                  |
| **Dead-letter queue (DLQ)**                | Route unprocessable messages for investigation instead of silent skip    |
| **Saga / process manager**                 | Coordinate long-running multi-step executions with compensating actions  |
| **Multi-currency support**                 | `currency` field on investments + FX conversion at execution             |
| **Cancel in-flight orders on delete**      | `CancelOrder` command to Order Domain when plan is deleted mid-execution |
| **Database migrations (Flyway/Liquibase)** | Replace `ddl-auto: validate` with versioned schema scripts               |


---

## AI Tool Usage

This project was built using **Cursor** with a two-phase AI-assisted workflow:

- **Planning** — [Claude Opus 4.6](https://www.anthropic.com/claude) in **Plan Mode** (read-only, no code changes) to discuss domain rules, evaluate architectural trade-offs, and validate design decisions before writing code.
- **Implementation** — Claude Sonnet as a pair-programmer for scaffolding, TDD, and iterative delivery.

### Planning phase — domain and design questions

Plan Mode was used to surface ambiguity and validate decisions early. Representative planning prompts:

**Domain logic**

> *"How do you determine `PARTIALLY_FILLED` vs `FULLY_FILLED`?"*

> *"Does `SELL` as `OrderDirection` in `CreateOrder` belong to an investment plan from a domain perspective?"*

> *"Should we add a `Currency` attribute to `PlanInvestment`?"*

> *"From a domain perspective, do we need to call `ExecutePlan` again for `PARTIALLY_FILLED` or `FULLY_REJECTED`?"*

**Cross-domain communication**

> *"How do you correlate `OrderExecuted` back to a `PlanExecution`?"*

Using AI during the planning phase helped clarify domain rules and validate design decisions before writing any code. Plan Mode's read-only constraint was intentional — it prevented premature implementation and kept the conversation at the design level.

### Implementation phase — prompts used

Below are representative prompts from each phase, with context on when and why they were used.

**Phase 1 — project scaffolding (session start)**

> *"Create a Spring Boot 3.4 Java 21 Maven project for the IVP Command Service. It must: consume Kafka topics `ivp-commands` and `order-events`, produce to `order-commands` and `ivp-events`, persist to PostgreSQL via Spring Data JPA. Use records for all DTOs. No REST endpoints. Generate: pom.xml, application.yml, a BaseIntegrationTest with Testcontainers for Kafka and PostgreSQL, and empty placeholder classes for CommandHandler, OrderEventHandler, and three use-case shells: CreatePlanUseCase, DeletePlanUseCase, ExecutePlanUseCase."*

Why: Getting the wiring skeleton right before any business logic avoided structural rework later.

**Phase 2 — domain model (before writing any use-case logic)**

> *"Design the JPA entity model for: Plan (aggregate root with investments, soft-delete status), PlanExecution (one per plan+date, unique constraint), PlanOrder (one per investment per execution, correlates to Order Domain via orderId). Show field-level annotations and the unique constraints needed for idempotency. Do not generate use cases yet."*

Why: Locking the persistence model early prevented the most expensive type of rework (schema migration mid-feature).

**Phase 3 — TDD for CreatePlan (first feature)**

> *"Write a failing integration test for CreatePlan happy path first: publish a CreatePlanCommand to `ivp-commands`, assert a PlanCreatedEvent appears on `ivp-events`, and assert the Plan row is persisted. Use the existing BaseIntegrationTest. Then implement CreatePlanUseCase.execute to make it pass. After that, add an idempotency test: publish the same commandId twice, assert only one PlanCreatedEvent is emitted and only one DB row exists."*

Why: Writing the test first forced a clean contract between the Kafka listener and the use case before any implementation existed.

**Phase 4 — idempotency strategy review**

> *"I'm using an `existsByCommandId` pre-check followed by a `DataIntegrityViolationException` catch for CreatePlan idempotency. Is this pattern safe under concurrent Kafka consumer threads? What are the failure modes? Suggest improvements if any."*

Why: I wanted a second opinion on the race condition window between the pre-check and the insert before relying on it in production-grade code.

**Phase 5 — Order Domain correlation design**

> *"The Order Domain's OrderExecuted and OrderFailed events only carry an orderId. My service needs to know which plan, execution, and instrument each order belongs to. Design the correlation approach: should I add IVP fields to the Order Domain schemas, or maintain a local lookup table? Show the trade-offs and implement the chosen approach."*

Why: This was the highest-stakes cross-domain design decision; getting AI to surface the trade-offs helped me arrive at the local `plan_orders` correlation store with a clear rationale.

**Phase 6 — ExecutionCompletionService (completion logic)**

> *"Implement ExecutionCompletionService. It should: be called after each order result is persisted; check if all PlanOrders for the execution are in a terminal state (FILLED or REJECTED); if yes, compute ExecutionResult (FULLY_FILLED / PARTIALLY_FILLED / FULLY_REJECTED) and publish PlanExecutionCompletedEvent; guard against duplicate completion using execution.status. Write the unit test first."*

Why: The completion logic has the most branching (three outcome paths plus the idempotency guard) — TDD here caught a missed status guard on the first iteration.

---

### What worked well

- **Phased TDD prompts** — Starting each phase with the test before the implementation produced well-structured tests and caught design issues early.
- **Plan-driven development** — Maintaining a phase plan kept scope controlled and made it easy to resume work across sessions without losing context.
- **Scaffolding generation** — JPA entities, Kafka config, Testcontainers base class, and record DTOs were generated accurately on the first pass.
- **Trade-off elicitation** — Asking AI to surface trade-offs (rather than just implement) for the correlation design and idempotency strategy produced useful input for architectural decisions.

### What required human oversight (AI limitations)

- **Business rule decisions** — Limits, soft-delete semantics, and "no auto-retry" required explicit product/domain choices. AI suggested plausible defaults but could not decide which was correct for a financial context.
- **Idempotency edge cases** — The `existsBy` pre-check + `DataIntegrityViolationException` catch pattern needed manual verification; AI initially suggested only the pre-check without the concurrent-safe catch, which is incorrect under multi-threaded consumers.
- **Test assertions** — Generated tests occasionally used overly loose assertions (checking event count without verifying payload fields). Every assertion was reviewed and tightened manually.
- **Context drift across sessions** — In long sessions, AI lost track of earlier decisions (e.g., the soft-delete convention) and occasionally re-proposed physical deletion. The phase plan file acted as an explicit memory anchor to correct this.
- **Spring Boot version assumptions** — AI occasionally generated deprecated configuration patterns from Spring Boot 2.x (e.g., `spring.kafka.consumer.value-deserializer` class names that changed in 3.x). These required manual correction.
- **Contract negotiation narrative** — The Order Domain correlation strategy, RFC/ADR process, and fallback documentation reflect architectural judgment and were written entirely by hand.

### Prompts that did not work as well

- **"Implement everything at once"** — Producing the full service in a single prompt led to incomplete idempotency and missing edge-case tests. The phased approach was significantly better.
- **Generic "add error handling"** — Without specifying the fire-and-forget Kafka pattern, AI defaulted to throwing exceptions rather than logging and skipping gracefully, which would have broken the consumer.

### Summary

AI was used as a **pair-programmer** for scaffolding, test generation, and implementation speed. Architectural decisions, business rules, idempotency guarantees, and test quality were reviewed and adjusted manually. The phased plan + TDD workflow was the highest-leverage pattern — without it, AI-generated output drifted toward incomplete coverage.