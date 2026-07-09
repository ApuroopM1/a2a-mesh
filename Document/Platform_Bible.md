# A2A Mesh — Platform Bible

> **v2.1** · The Enterprise AI Reliability Control Plane for Multi-Agent, Multi-Cloud Systems
> Author: Apuroop Mummaneni · Markdown export generated 2026-07-09

> [!IMPORTANT]
> **Build-status note (as of 2026-07-09), ahead of the tags below.** This MD is a faithful export of Bible v2.1; several in-document tags now understate reality. Current: **P1 Execution Ledger — BUILT & VERIFIED** (hash chain, 10/10). **P3 keystone — CORE BUILT** (Saga rollback, state replay, model-I/O replay). **P2 State Management — MINIMAL BUILT** (checkpoint/resume + crash-recovery proof). **P4 — BUILT (basic).** **P5 — not built.** See `ROADMAP_TRACKER.md` for the live tracker.

---

| **Field**              | **Detail**                                                                 |
|------------------------|----------------------------------------------------------------------------|
| Document               | A2A Mesh Platform Bible v2.1 — single bound operating manual               |
| Author & Owner         | Apuroop Mummaneni                                                          |
| Audience               | Staff/Principal/Distinguished engineers; enterprise CTOs; design partners  |
| Companion artifacts    | PRD, TAD v1.0, FSD v1.0, Reference Architecture Guide                      |
| Status discipline      | BUILT / IN BUILD / DESIGN tags carried on every pillar; nothing overstated |
| Primary near-term goal | Validate the control plane in a medium-enterprise sandbox pilot            |

**How to Read This Bible**

This is a single operating manual for A2A Mesh, organized into six
parts. It is written so different readers can enter at different points:
a CTO reads Parts I, II, and VI; a Staff Engineer reads Parts II through
IV; a design partner's platform team reads Parts II, III, and V. Every
part is self-contained enough to read alone, and cross-references the
others where they connect. The spine is deliberate: the problem first,
then the philosophy that names the category, then the five pillars that
are the product, then the capabilities that support them, then how the
platform lands in real verticals, and finally where the build is going.

| **Part** | **Title**                                           | **Primary reader**                      |
|----------|-----------------------------------------------------|-----------------------------------------|
| I        | The Problem                                         | CTO, product, strategy                  |
| II       | Platform Philosophy — the Reliability Control Plane | CTO, Staff / Principal engineers        |
| III      | The Five Pillars                                    | Staff / Principal engineers, architects |
| IV       | Supporting Capabilities                             | Integrating engineers, contributors     |
| V        | Industry Reference Architectures                    | Architects, design partners             |
| VI       | Roadmap, Commercialization & Positioning            | Product, commercial, partners           |

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>The honesty contract of this document</strong></p>
<p>This Bible describes a platform that is partially built. The
enforcement pillar is live in production; the transaction coordinator
and replay engine are in build; interop, audit, and the full
control-plane surface are designed. Every pillar is tagged. Nothing here
should be read as 'this all runs today.' The near-term purpose of the
whole document is to support a sandbox pilot at a medium enterprise —
which will test the working software, not the prose. The document serves
the pilot; it does not replace it.</p></td>
</tr>
</tbody>
</table>

**Table of Contents**

*Right-click and choose Update Field in Word to populate page numbers.*

**PART I**

**The Problem**

*Why a reliability control plane has to exist*

**1. The Problem A2A Mesh Exists to Solve**

Enterprises are deploying AI agents that act — moving money, changing
records, provisioning access, exchanging regulated data — and
increasingly those agents delegate across vendor and cloud boundaries.
The orchestration frameworks handle execution inside their own runtime
well. But the moment an agent in one framework delegates to an agent in
another, on another cloud, the system loses four guarantees at once: it
cannot enforce what the cross-boundary call is allowed to do, cannot
guarantee the multi-step action completes atomically, cannot
deterministically reproduce a failure, and cannot produce
regulator-grade proof of what occurred.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>The one-sentence thesis</strong></p>
<p>Enterprise multi-agent reliability is an enforcement problem, not an
observability problem: it requires a layer inline on the cross-vendor,
cross-cloud path that can prevent, coordinate, reconstruct, and prove
agent action — and that layer does not exist as a category yet. A2A Mesh
is a reference implementation of it.</p></td>
</tr>
</tbody>
</table>

**1.1 Why Observability Is Not Enough**

Observation happens after the consequential action. A dashboard that
reports an agent leaked a field or left a cross-system transaction
half-committed does not prevent the leak or repair the transaction. For
advisory agents this gap is tolerable; for acting agents it is not — and
enterprises are deploying acting agents. The reliability layer must be
inline and able to act, not beside the path and able only to record.

**1.2 Why This Is a Stack, Not a Feature**

The problem spans vendors and clouds, which is precisely why it cannot
be a feature inside any single framework. A framework solving this in
its own runtime leaves the cross-vendor case — the hard case — unsolved,
and a framework owner is structurally disinclined to build a symmetric
layer that treats competitors as peers. This is the same reason the
service mesh became a distinct layer in microservices rather than a
feature of any one web framework. A2A Mesh is that layer for agents.

**PART II**

**Platform Philosophy**

*The category, the plane separation, and the differentiation*

**2. The Category: An Enterprise AI Reliability Control Plane**

A2A Mesh is best understood as a category first and a product second.
The category is the enterprise AI reliability control plane: the
operating layer that sits above agent frameworks and below enterprise
applications, and gives an operator unified control over distributed AI
execution — the ability to prevent, coordinate, reconstruct, and prove
what agents do across vendors and clouds. That is the headline a CTO
should be able to repeat back after the first two pages.

The control plane is realized as a stack of five capabilities — the
model beneath the headline. Each pillar is independently valuable and
each builds on the one below, so a customer adopts the bottom pillar for
immediate value and grows upward. The headline names what it is; the
stack names how it is built and adopted.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>┌─────────────────────────────────────────┐</p>
<p>│ ENTERPRISE AI RELIABILITY CONTROL PLANE (headline) │</p>
<p>└─────────────────────────────────────────┘</p>
<p>realized as ↓ the five-pillar stack (the model)</p>
<p>┌─────────────────────────────────────┐</p>
<p>│ 5. RELIABILITY CONTROL PLANE operate + forensics │ IN BUILD</p>
<p>│ 4. POLICY &amp; GOVERNANCE inline enforcement │ BUILT (basic)</p>
<p>│ 3. RECOVERY &amp; REPLAY coordinate + replay │ IN BUILD &lt;-
keystone</p>
<p>│ 2. STATE MANAGEMENT durable state │ IN BUILD</p>
<p>│ 1. EXECUTION LEDGER immutable history │ IN BUILD (capture
BUILT)</p>
<p>└─────────────────────────────────────┘</p></td>
</tr>
</tbody>
</table>

*Figure: The control plane is the category; the five pillars are the
model. The ledger is the foundation every other pillar records to; the
control plane is the operator surface over all of them.*

**2.1 The Adoption Path**

The entry point is the enforcement gate in Pillar 4 — already built, and
valuable alone. From there the customer grows into the ledger and state
that make execution durable, then coordination and replay (the keystone
that makes it a transaction mesh), then the full control-plane surface.
No customer must buy the whole stack at once; each pillar stands on its
own. This is what makes a sandbox pilot viable: a design partner can
adopt enforcement plus the ledger and see value before the upper pillars
exist.

**2.2 Control Plane and Data Plane**

A2A Mesh is a control plane plus an inline data-plane proxy. The data
plane sits on the agent-to-agent path and does the minimum synchronous
work to make a correct decision; everything durable and heavy is pushed
asynchronously to the control plane. Control and data are separate
failure domains — a control-plane outage never stops customer traffic.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>DATA PLANE (hot path) | CONTROL PLANE (async, separate
domain)</p>
<p>===============================|=========================================</p>
<p>Proxy Engine | Route Service &lt;-&gt; Snapshot Store</p>
<p>- ingress / policy eval | Policy Service &lt;-&gt; Replay Store</p>
<p>- schema translate | Audit Service &lt;-&gt; Audit Store</p>
<p>- coordinator hook | Coordinator Workers (Saga / 2PC state)</p>
<p>- capture (async) --- events -&gt; (Pub/Sub) ---------^</p></td>
</tr>
</tbody>
</table>

*Figure: Control/data separation. The proxy is the only hot-path
component; storage, signing, and coordination are async.*

**2.3 Strategic Differentiation**

| **Against**               | **How A2A Mesh differs**                                                                         |
|---------------------------|--------------------------------------------------------------------------------------------------|
| Agent observability tools | They record after the fact; A2A Mesh enforces inline, before the action                          |
| Framework-native features | They govern one runtime; A2A Mesh governs the space between runtimes, symmetrically              |
| Durable-execution engines | They make one framework's workflows durable; A2A Mesh coordinates across vendors it does not own |
| APM / tracing incumbents  | They correlate telemetry; A2A Mesh coordinates transactions and compensates failures             |
| Compliance tooling        | It audits systems of record; A2A Mesh sits inline on live agent traffic                          |

**2.4 The Multi-Cloud Dimension**

The differentiation sharpens in multi-cloud. Enterprise agents
increasingly span clouds — a Vertex agent on GCP delegating to a Bedrock
agent on AWS to a Copilot agent on Azure. Each cloud's native tooling
stops at its own boundary. A2A Mesh is cloud-neutral by construction: it
sits on the path between agents regardless of which cloud each runs on,
which is exactly the position from which cross-cloud reliability can be
enforced. This is the property that a single cloud vendor is
structurally least able to replicate.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>The sentence a CTO should be able to repeat</strong></p>
<p>A2A Mesh is the reliability control plane that sits above agent
frameworks and below enterprise applications, providing an immutable
execution ledger, durable state, recovery and replay, governance, and
unified operational control for distributed AI systems — inline on the
cross-vendor, cross-cloud path where no single incumbent can neutrally
sit.</p></td>
</tr>
</tbody>
</table>

**PART III**

**The Five Pillars**

*The product — each pillar with its architecture, entities, and status*

**3. The Pillars at a Glance**

Everything in the product maps to one of five pillars. This section
states each pillar's job, the components and entities that implement it,
and its honest build status. The pillars share a small domain model —
six entities carry the whole system — given once here and referenced
throughout.

**3.1 Shared Domain Model**

The domain is small and deliberately so. Six entities carry the whole
model; everything else is derived.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>Route { route_id, version, mode, hybrid_boundary,
trust_domain,</p>
<p>policy_refs[], steps[], fidelity_threshold, fail_mode }</p>
<p>Step { id, target_agent, mode, compensation{action,params},</p>
<p>timeout_ms, retry{max,backoff_ms} }</p>
<p>Transaction { transaction_id, route_id, route_version,
source_agent,</p>
<p>status, initiated_at, ended_at, policy_decisions[] }</p>
<p>Snapshot { snapshot_id, transaction_id, step_index, source_agent,</p>
<p>target_agent, semantic_state_hash, payload_blob_ref,</p>
<p>signature, created_at }</p>
<p>ReplayEntry { cache_key, prompt, sampling, model_id,
model_version,</p>
<p>response, latency_ms, captured_at }</p>
<p>AuditRecord { audit_id, transaction_id, event_type,
event_payload,</p>
<p>signature, created_at }</p></td>
</tr>
</tbody>
</table>

**3.2 Component & Status Map**

| **Component**            | **Pillar** | **Responsibility**                                           | **Status**                                     |
|--------------------------|------------|--------------------------------------------------------------|------------------------------------------------|
| Proxy Engine             | P4 / P1    | Intercept, policy eval, translate, capture, coordinator hook | BUILT (enforce+capture); IN BUILD (coord hook) |
| Snapshot Store           | P1 / P2    | Content-addressed, signed state snapshots                    | IN BUILD                                       |
| Coordinator Workers      | P3         | Drive 2PC/Saga state machines; dispatch compensations        | IN BUILD                                       |
| Replay Store             | P3         | Cache model I/O for deterministic replay                     | IN BUILD                                       |
| Route Service            | P3 / P5    | Serve versioned routes + compensation maps                   | IN BUILD                                       |
| Policy Service           | P4         | Compile CEL/Rego; push to proxy                              | BUILT (basic); DESIGN (CEL)                    |
| Audit Service            | P1 / P5    | Sign records; build regulator packages                       | DESIGN                                         |
| Public Stats / Dashboard | P5         | Sanitized aggregate stats, live read-only surface            | BUILT                                          |
| Schema Translator        | P4 / IV    | Bidirectional A2A \<-\> framework mapping                    | DESIGN                                         |

**4. Pillar 1 — Execution Ledger**

The immutable, content-addressed record of everything that happens.
**\[IN BUILD\]** (capture **\[BUILT\]**)

The ledger is the foundation the whole control plane records to — Git
plus an event store for AI execution. Every boundary cross is captured,
snapshotted, and signed; every record is addressed by SHA-256 of its
canonical content, which gives deduplication, tamper-evidence, and
idempotency for free. Capture is live today; durable snapshots and
signed audit records are in build and design respectively. The ledger
holds Snapshot and AuditRecord entities and is fed by the event model
below.

**4.1 Event Model — How the Ledger Is Written**

The mesh is event-driven off the hot path: the synchronous proxy emits
events that asynchronous consumers process into snapshots, audit
records, and telemetry. This is what keeps the hot path fast — the proxy
fires events and does not wait for durable processing.

| **Event**             | **Emitted when**                    | **Consumed by**       | **Carries**                   |
|-----------------------|-------------------------------------|-----------------------|-------------------------------|
| call.intercepted      | A call passes ingress validation    | Capture, telemetry    | envelope, context, txn id     |
| policy.decided        | A policy allow/block is made        | Decision log, audit   | decision, policy hash, reason |
| step.completed        | A transaction step commits          | Coordinator, snapshot | step id, output ref           |
| step.failed           | A transaction step fails            | Coordinator           | step id, error                |
| compensation.fired    | A compensation is invoked           | Audit, telemetry      | step id, comp action          |
| transaction.terminal  | A txn reaches a terminal state      | Audit, telemetry      | final status                  |
| translation.completed | A schema translation runs           | Snapshot, telemetry   | fidelity report               |
| degradation.raised    | Drift / stale-config / comp failure | Alerting              | type, detail                  |

**4.2 Ledger Invariants**

- **Immutability.** A Route version is immutable once published; a
  change creates a new version. An AuditRecord is immutable and signed;
  modification is detectable via the Merkle chain.

- **Exact provenance.** A Transaction records the exact route_version it
  executed under.

- **Content-addressed dedup.** A ReplayEntry is unique by cache_key =
  hash(prompt + sampling + model + version); identical calls share one
  entry.

- **At-least-once, ordered per transaction.** Consumers are idempotent,
  so redelivery is safe; events for a given transaction_id are processed
  in order.

**5. Pillar 2 — State Management**

Durable workflow, transaction, and agent state — so execution can be
paused, moved, and resumed. **\[IN BUILD\]**

State management is what separates a durable control plane from a
best-effort proxy, and it is treated here as a first-class pillar rather
than a side-effect of replay. The coordinator is a durable state
machine, one instance per in-flight transaction, persisted after every
state transition so a worker crash never loses progress. Alongside
coordinator state, the mesh captures the semantic state hash and a
context-window snapshot at each boundary cross, so the state of the
conversation — not just its telemetry — is recoverable.

**5.1 State Model**

| **Entity**     | **States**                                                         | **Terminal states** |
|----------------|--------------------------------------------------------------------|---------------------|
| Transaction    | RUNNING -\> {COMMITTED, COMPENSATED, ABORTED, COMPENSATION_FAILED} | all but RUNNING     |
| Route          | DRAFT -\> PUBLISHED (immutable)                                    | PUBLISHED           |
| Policy         | DRAFT -\> SHADOW -\> ENFORCING                                     | ENFORCING           |
| Replay session | REQUESTED -\> RUNNING -\> {COMPLETE, FAILED}                       | COMPLETE, FAILED    |

**5.2 What Is Made Durable**

- **Transaction state.** The coordinator's position in the Saga/2PC
  state machine, persisted per transition.

- **Snapshot state.** Content-addressed, signed Snapshot per boundary
  cross — the durable substrate the ledger and replay both read.

- **Semantic & context state.** semantic_state_hash and
  context_window_snapshot, so a step can be reconstructed with the
  inputs it actually saw.

- **Checkpoints.** The unit from which recovery resumes instead of
  restarting (Pillar 3).

**6. Pillar 3 — Recovery & Replay (the Keystone)**

Resume instead of restart; reproduce failures deterministically. This is
the keystone that turns an enforcement proxy into a reliability control
plane. **\[IN BUILD\]**

The single most important component is the transaction coordinator — the
component whose sandbox demonstration converts 'interesting idea' into
'we would deploy this.' It is a durable state machine that drives atomic
multi-agent transactions and, on failure, compensates cleanly rather
than leaving a half-committed cross-system mess.

**6.1 Saga (default)**

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>[START] -&gt; step1 -ok-&gt; step2 -ok-&gt; ... -&gt; stepN
-ok-&gt; [COMMITTED]</p>
<p>| | |</p>
<p>fail fail fail</p>
<p>v v v</p>
<p>[ABORTED] compensate(1) compensate(N-1..1)</p>
<p>| |</p>
<p>v v</p>
<p>[COMPENSATED] [COMPENSATED]</p>
<p>Invariant: every txn ends COMMITTED | COMPENSATED | ABORTED |</p>
<p>COMPENSATION_FAILED within bounded time. Never stuck
RUNNING.</p></td>
</tr>
</tbody>
</table>

*Figure: Saga state machine — the default cross-vendor coordination
mode.*

**6.2 2PC and Hybrid**

For customer-controlled participants within a hop budget, strict
two-phase commit is available. Most real routes are hybrid: 2PC for the
trusted in-org prefix, Saga for the untrusted third-party suffix, split
at a declared boundary. This mirrors the reality of multi-cloud
enterprise workflows, where the first steps are internal and the later
steps cross to partners.

**6.3 Recovery & Deterministic Replay**

Recovery resumes a failed workflow from its last checkpoint rather than
restarting it: a replacement coordinator rehydrates from persisted state
within a bounded window. Deterministic replay reconstructs a past
execution exactly by serving cached, content-addressed model I/O, so a
failure can be reproduced offline — the mechanism behind forensics in
Pillar 5. Replay runs in full, checkpoint, or modified mode.

| **Failure**                       | **Designed response**                                |
|-----------------------------------|------------------------------------------------------|
| Downstream step fails             | Saga compensation in reverse order; ends COMPENSATED |
| Coordinator worker dies           | Replacement rehydrates from persisted state; \<= 30s |
| Control plane unreachable         | Proxy serves from last-known-good cache; flags stale |
| Policy engine cannot evaluate     | Per-route fail_mode (closed/open); always audited    |
| Lossy translation below threshold | Fail-closed 409; nothing forwarded                   |
| Compensation permanently fails    | COMPENSATION_FAILED; pages on-call; audit record     |

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>Why this is the keystone for the sandbox
pilot</strong></p>
<p>The enforcement gate (built) demonstrates governance. But what a
design partner's platform team most needs to see in their sandbox is a
real failure rolling back cleanly — a half-finished cross-cloud
transaction compensating to a consistent state. That is the coordinator.
Until it runs, the pilot cannot demonstrate its central value. It is the
single highest-leverage build in this document.</p></td>
</tr>
</tbody>
</table>

**7. Pillar 4 — Policy & Governance**

Inline enforcement of what a cross-boundary call is allowed to do — the
one pillar live in production. **\[BUILT\]** (basic)

The enforcement gate is the entry point to the whole stack and the layer
running today. It evaluates each cross-agent call inline and allows,
blocks, or routes it before the action occurs. Policy is compiled and
pushed to the proxy; a shadow mode lets a proposed policy be evaluated
against real traffic before it enforces. Basic enforcement is built;
CEL/Rego policy compilation is in design.

**7.1 Governance Controls**

- **Fail toward safety, configurably.** Fail-open vs. fail-closed is a
  per-route/per-policy choice, never a global default, and always
  recorded.

- **Scoped roles.** Management-plane access is role-scoped: Admin,
  Incident-Response, Auditor, Read.

- **Auditor-of-the-auditor.** Auditor access is itself audited.

- **Data-plane auth.** Per-tenant X-API-Key, rotatable; rotation
  invalidates old-key sessions.

**8. Pillar 5 — Reliability Control Plane**

The operator surface over every workflow — see, pause, resume, cancel,
replay, inspect — plus AI execution forensics. **\[IN BUILD\]** (public
stats **\[BUILT\]**)

The control plane is where an operator exercises the four lower pillars
as one system. A live, sanitized public stats surface is already
deployed; the full operator console — the ability to see every workflow
and pause, resume, cancel, replay, and inspect it — is in build over the
Route, Policy, Replay, and Audit services.

**8.1 AI Execution Forensics**

Observability answers what happened. The control plane is built to
answer the harder question an enterprise asks after an incident: why did
this specific cross-vendor transaction fail, and can we reproduce it
exactly? Because every boundary cross is captured and signed (Pillar 1)
and every model call is content-addressed for deterministic replay
(Pillar 3), an AI incident becomes a query against recorded execution
rather than an exercise in log archaeology.

Because the domain model records route version, model version, policy
decisions, and signed snapshots, the mesh is designed to answer directly
from its own records:

- Which agent produced the divergent output, and under which immutable
  route version?

- Which model and model version executed at the failing step?

- Which policy decision or schema translation immediately preceded the
  failure?

- What changed between a successful run and a later failed one on the
  same route?

- Can the failed branch be replayed deterministically, in isolation,
  without re-firing side effects?

Forensics is not a separate build. It is what the ledger, replay, and
audit layers deliver operationally, and it is exactly as complete as
they are: capture is live, deterministic replay and signed lineage are
in build. Naming it makes explicit why an inline, recording position
beats an after-the-fact observing one — the same reason the stack
enforces rather than watches.

**PART IV**

**Supporting Capabilities**

*The engineering, APIs, and integrations the pillars rest on*

**9. Engineering Principles**

- **The hot path is sacred.** Synchronous work is paid on every
  transaction. Anything not required for the allow/block/route decision
  is pushed async.

- **Fail toward safety, configurably.** Fail-open vs. fail-closed is a
  per-route/per-policy choice, never a global default, and always
  recorded.

- **Separate control from data, physically.** Different deployables,
  different failure domains.

- **Everything is content-addressed.** Snapshots, replay entries, audit
  records addressed by SHA-256 of canonical content — dedup,
  tamper-evidence, idempotency for free.

- **Standards over invention.** OTel, CEL, A2A envelope, OpenAPI/gRPC.
  Proprietary formats are a liability.

**10. Coding Standards**

| **Area**      | **Standard**                                                                   |
|---------------|--------------------------------------------------------------------------------|
| Languages     | Python 3.11+ (alpha, control plane); Rust/Tokio (GA data-plane hot path)       |
| Style         | Black + Ruff (Python); rustfmt + clippy (Rust). Enforced in CI.                |
| Typing        | Full type hints in Python; no untyped public functions                         |
| Tests         | Unit + contract tests per component; chaos tests for the coordinator           |
| API contracts | OpenAPI for REST, protobuf for gRPC; contract is source of record              |
| Config        | Declarative YAML/JSON; no behavior in imperative config                        |
| Secrets       | Never in code or logs; env vars / secret manager; .env and env.yaml gitignored |
| Commits       | Conventional commits; every change traces to an FR or ADR                      |

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>The secrets standard is not theoretical</strong></p>
<p>This project has already had one live-secret exposure incident,
remediated by full key rotation. The standard — secrets never in code,
logs, or terminal output that could be captured; .env and env.yaml
always gitignored; rotation on any suspected exposure — is written in
blood, not aspiration. It is the one standard with zero
tolerance.</p></td>
</tr>
</tbody>
</table>

**11. Testing & Validation Standards**

- **Correctness before scale.** A component is proven correct against
  the Chaos Testbed before its performance is optimized.

- **The never-stuck invariant is the top test.** Every transaction
  reaches a terminal state under injected faults — the single most
  important assertion.

- **Rollback success rate is the golden metric.** Of transactions that
  failed, 100% must compensate cleanly with zero orphaned records.

- **Performance is regression-gated.** The 15ms P99 budget is a CI gate,
  not a hope.

**12. API Reference**

Two surfaces: the data-plane interception endpoint (the hot path the
proxy serves) and the control-plane management API (routes, policies,
replay, audit). Both are REST + gRPC. The OpenAPI and protobuf
definitions are the authoritative source of record; this section is the
human-readable reference.

**12.1 Data-Plane API — POST /v1/intercept**

The endpoint the proxy exposes to receive a cross-agent call. A2A v1
envelope plus three mesh additions: mandatory transaction_id, per-call
mode, and fidelity_threshold.

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p>POST /v1/intercept Header: X-API-Key: &lt;key&gt;</p>
<p>{</p>
<p>"transaction_id": "tx_...", "mode": "saga|2pc|hybrid",</p>
<p>"source_agent": "...", "target_agent": "...",</p>
<p>"current_step": 14,</p>
<p>"payload": { "semantic_state_hash": "...",</p>
<p>"context_window_snapshot": "...",</p>
<p>"tools_available": [...] },</p>
<p>"policy_context": { "trust_domain": "...",</p>
<p>"data_classification": "..." },</p>
<p>"fidelity_threshold": 0.95,</p>
<p>"timestamp": "2026-06-23T15:45:00Z"</p>
<p>}</p></td>
</tr>
</tbody>
</table>

| **HTTP** | **status**               | **Meaning**                                                 |
|----------|--------------------------|-------------------------------------------------------------|
| 200      | forwarded                | Allowed, translated if needed, forwarded; response returned |
| 400      | invalid_request          | Missing/invalid mandatory field or bad enum                 |
| 401      | unauthorized             | Missing or invalid X-API-Key                                |
| 403      | blocked                  | A policy blocked the call; body names policy + reason       |
| 409      | fidelity_below_threshold | Lossy translation below route threshold; fail-closed        |
| 413      | payload_too_large        | Payload exceeds configured maximum at admission             |
| 503      | degraded                 | Control plane / coordinator degraded; body states fail_mode |

**12.2 Control-Plane API**

| **Method + Path**                  | **Purpose**                                  | **Scope**         |
|------------------------------------|----------------------------------------------|-------------------|
| POST /v1/routes                    | Publish a versioned route + compensation map | Admin             |
| GET /v1/routes/{id}                | Fetch a route (any version)                  | Admin/Read        |
| POST /v1/policies                  | Publish a policy; ?shadow=true supported     | Admin             |
| POST /v1/policies/{id}/shadow-eval | Replay last N txns against a proposed policy | Admin             |
| POST /v1/replay                    | Start a replay (full\|checkpoint\|modified)  | Incident-Response |
| GET /v1/replay/{id}                | Replay session status + diff                 | Incident-Response |
| GET /v1/decisions                  | List recent policy decisions \[BUILT\]       | API key           |
| GET /v1/transactions/{id}          | Full transaction lineage                     | Read/Audit        |
| POST /v1/audit/packages            | Assemble a signed audit package              | Auditor           |
| GET /public/stats                  | Sanitized aggregate stats, no auth \[BUILT\] | Public            |

**13. Runtime Adapters & Interop**

Framework-agnostic adapters so the mesh works with whichever agent stack
the enterprise chose. **\[DESIGN\]**

Interop is what lets the control plane be neutral in practice, not just
in principle. A Schema Translator maps bidirectionally between the A2A
envelope and each framework's native call format, with a fidelity check
that fails closed below a per-route threshold. Adapters are planned for
the runtimes enterprises actually run — Google ADK, LangGraph, CrewAI,
Semantic Kernel, and MCP servers — each exposing its agents to the mesh
without code rewrites. This pillar-supporting layer is in design;
translation fidelity is the gating correctness concern.

**14. Observability, Multi-Tenancy, Cost & Security**

- **OTel-native observability.** Every mesh event also surfaces as an
  OpenTelemetry span with GenAI semantic conventions, so the customer's
  existing APM (Jaeger, Grafana, Datadog) sees the full picture without
  a second integration.

- **Backpressure-aware.** Under sustained overload, non-critical events
  (sampled capture) are shed before the synchronous decision path is
  ever affected.

- **Multi-tenancy.** Per-tenant keys and isolation are a platform
  property; single-tenant managed deployment is offered for regulated
  buyers.

- **Cost controls.** Token and transaction accounting flow from the
  ledger; per-route budgets and quotas are a policy concern in Pillar 4.

**PART V**

**Industry Reference Architectures**

*How the control plane lands in regulated verticals*

**15. How to Read These**

Each reference architecture is a design pattern, not a shipped
integration — status DESIGN unless noted. Each takes a real
cross-vendor, cross-cloud transaction in the vertical and shows which
pillar carries which guarantee. The point is to make the abstract
pillars concrete for an architect evaluating fit, and to show that the
same five pillars serve every regulated vertical without bespoke rework.

**16. Banking — Cross-Vendor Payment / Loan Origination**

A customer-facing agent on one cloud originates a loan; it delegates KYC
to a vendor agent, funds movement to a core-banking agent, and
disclosure delivery to a third. The transaction must be atomic — no
funds move if KYC fails — and every step must be provable to a
regulator.

- **Pillar 4 (Policy).** Blocks the funds-movement call unless KYC
  returned PASS and data classification permits the counterparty.

- **Pillar 3 (Coordination).** Hybrid mode: 2PC across the in-org KYC +
  core-banking prefix, Saga to the third-party disclosure vendor; a
  failed disbursement compensates the hold.

- **Pillar 1 + 5 (Ledger + Forensics).** Signed lineage of every step
  assembles into a regulator-grade audit package; a disputed transaction
  is replayed exactly.

**17. Telecom — Service Provisioning Across BSS/OSS Agents**

An order agent provisions a service by delegating across billing (BSS),
network activation (OSS), and a partner SIM vendor — frequently on
different clouds. Partial provisioning (billed but not activated) is the
expensive, common failure.

- **Pillar 3.** Saga coordination guarantees that a failed network
  activation compensates the billing step; the order never ends
  billed-but-inactive.

- **Pillar 2 (State).** Durable transaction state lets a provisioning
  flow that stalls on a slow OSS step resume from checkpoint instead of
  restarting the whole order.

- **Pillar 5.** The operator sees stuck provisioning transactions and
  cancels or replays them from one console.

**18. Healthcare — Claims & PHI Exchange**

A claims agent exchanges PHI across a payer agent, a clearinghouse
agent, and a provider system. Every PHI-bearing boundary cross is
regulated, and minimum-necessary disclosure must be enforced inline, not
audited after.

- **Pillar 4.** Inline enforcement redacts or blocks fields that exceed
  minimum-necessary before they cross a trust domain — prevention, not
  post-hoc detection.

- **Pillar 1.** Immutable, signed AuditRecords give HIPAA-grade proof of
  exactly what PHI moved where.

- **Pillar 5.** Forensics answers 'which field crossed to which vendor,
  under which policy version' for a breach inquiry.

**19. Insurance — Claims Adjudication**

An adjudication agent orchestrates fraud-scoring, third-party appraisal,
and payout agents. The adjudication must be reconstructable for appeals,
and a payout must never fire against a later-reversed fraud decision.

- **Pillar 3.** Coordination sequences fraud-score -\> appraise -\> pay;
  a reversed fraud decision compensates the payout branch.

- **Pillar 3 (Replay).** Deterministic replay reconstructs the exact
  model I/O behind an adjudication for an appeal, months later.

- **Pillar 1.** Content-addressed ledger proves the appraisal inputs
  were not altered between decision and appeal.

**PART VI**

**Roadmap, Commercialization & Positioning**

*Where the build goes, how it is adopted, and how it is honestly
positioned*

**20. Roadmap Principle**

The roadmap is sequenced by dependency and by the near-term goal: a
sandbox pilot at a medium enterprise. Everything in V1 exists to make
that pilot demonstrate real value; V2 and V3 follow once the pilot
validates the core.

**21. Versions**

| **Version** | **Theme**            | **Delivers**                                                                         | **Gating proof**                                          |
|-------------|----------------------|--------------------------------------------------------------------------------------|-----------------------------------------------------------|
| V1          | Enforce & Coordinate | Policy gate \[BUILT\], Saga coordinator, basic replay, CEL-lite                      | Chaos Testbed passes; sandbox pilot shows a real rollback |
| V2          | Interoperate & Prove | Schema translation, 2PC/hybrid, audit packages, full CEL, checkpoint/modified replay | Auditor accepts a package; cross-vendor workload in prod  |
| V3          | Scale & Federate     | Rust data plane, cross-org federation, full matrix, drift detection, FedRAMP track   | 15ms P99 under load; federated txn with dual-side lineage |

**22. The Sandbox Pilot Path**

| **Stage**   | **What must be true**                                                                       |
|-------------|---------------------------------------------------------------------------------------------|
| Pre-pilot   | Saga coordinator built; Chaos Testbed passes locally (rollback 100%, 0 orphans)             |
| Deploy      | Mesh stood up in the partner's sandbox via Terraform; their agents routed through it        |
| Demonstrate | A real cross-cloud transaction fails and compensates cleanly, visibly, in their environment |
| Measure     | MTTR reduction, debug token savings, and audit-prep time measured against their baseline    |
| Decide      | Partner attests value; basis for broader rollout or reference                               |

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>The pilot tests software, not documents</strong></p>
<p>This Bible supports the pilot by giving the partner's security,
platform, and compliance teams something rigorous to evaluate. But the
pilot succeeds or fails on the working software — specifically on the
coordinator demonstrating a clean rollback in their sandbox. The single
highest-leverage build for everything in this roadmap is the Saga
coordinator. Until it runs, the pilot cannot demonstrate its central
value.</p></td>
</tr>
</tbody>
</table>

**23. Open-Core Model**

| **Layer**                            | **Model**                       | **Rationale**                                  |
|--------------------------------------|---------------------------------|------------------------------------------------|
| Reference proxy + SDKs               | Open source (Apache 2.0)        | Maximize adoption; lower the barrier to trying |
| Managed control plane                | Per-transaction tiered          | Align price to value captured                  |
| Compliance packages (HIPAA/PCI/SOC2) | Annual subscription per package | High willingness-to-pay in regulated verticals |
| Single-tenant managed deployment     | Platform fee + transaction fee  | Required for regulated buyers; high margin     |

**24. Adoption Motion**

- **Bottoms-up entry.** A platform engineer adopts the open-source
  enforcement gate for immediate value.

- **Land on coordination.** The transaction layer converts the free gate
  into a paid reliability control plane.

- **Expand to compliance.** Regulated verticals add audit packages — the
  highest willingness-to-pay layer.

- **Standardize across BUs.** The architect makes it the cross-vendor
  standard for the enterprise.

**25. Design-Partner Strategy**

The first three design partners must generate referenceable use cases
and exercise the parts that matter — cross-vendor transactions under
real fault conditions. Target profile: a regulated vertical (healthcare
payer, mid-market bank, or federal contractor), at least two production
agent pipelines spanning two vendor frameworks, a named
platform-engineering owner with budget, and a contractual reference
posture (public case study at GA or private reference under NDA).

**26. What an Evaluator Is Actually Assessing**

When a larger platform or an enterprise CTO evaluates A2A Mesh for
partnership or integration, they are assessing four things. This section
states them plainly and gives the honest answer to each — because a
positioning document that overstates fails exactly the technical
scrutiny it is meant to survive.

| **What they assess**             | **The honest position**                                                                                                      |
|----------------------------------|------------------------------------------------------------------------------------------------------------------------------|
| Is the problem real and growing? | Yes — cross-vendor, cross-cloud agent action is rising and its failure modes are expensive and recurring                     |
| Is the architecture sound?       | Yes — the inline-enforcement + coordination design is defensible and documented (Parts II-IV)                                |
| Is it actually built?            | Partially — enforcement is live; the coordinator and replay are in build; interop/audit/scale are designed                   |
| Is it differentiated?            | Yes on position (inline, symmetric, cross-cloud); the moat is the reference implementation and adoption, not novel invention |

**27. Why This Is Strategically Different**

The strategic difference is positional, not merely featural. A2A Mesh
sits inline on the cross-vendor, cross-cloud path — a position from
which enforcement is possible and which a single cloud or framework
vendor is structurally least able to occupy neutrally. That neutrality
is the strategic asset: it is valuable precisely to the extent that no
single incumbent can credibly own the space between all of them.

**28. Evaluation Path for a Partner**

| **Step**                    | **What the partner does**                                      |
|-----------------------------|----------------------------------------------------------------|
| 1\. Read the architecture   | Parts II-IV of this Bible; assess soundness                    |
| 2\. Run the reference       | Stand up the open-source enforcement gate; see it block a call |
| 3\. Sandbox the coordinator | Route real agents through the mesh; watch a failure compensate |
| 4\. Measure value           | MTTR, debug cost, audit-prep time vs. their baseline           |
| 5\. Decide                  | Adopt, partner, or reference — on evidence, not narrative      |

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>The honest positioning standard</strong></p>
<p>This document positions A2A Mesh for partnership and evaluation on
the strength of a real problem, a sound architecture, and a working
enforcement plane — with the build status stated plainly at every step.
It deliberately does not present the project as a finished platform or
as an acquisition-ready asset, because a pre-pilot control plane is
neither, and claiming otherwise would fail the technical scrutiny of
exactly the Staff, Principal, and Distinguished engineers this document
is written for. The strongest position is the true one: a
well-architected reliability control plane, partially built, seeking
sandbox validation.</p></td>
</tr>
</tbody>
</table>

<table>
<colgroup>
<col style="width: 100%" />
</colgroup>
<tbody>
<tr class="odd">
<td><p><strong>End of the Platform Bible</strong></p>
<p>A2A Mesh Platform Bible v2.1. A single operating manual reorganized
around one idea: the Enterprise AI Reliability Control Plane, realized
as a five-pillar stack — Execution Ledger, State Management, Recovery
&amp; Replay, Policy &amp; Governance, and the Control Plane itself. The
near-term goal it serves is a medium-enterprise sandbox pilot — and the
one build that unlocks that pilot is the Saga transaction
coordinator.</p></td>
</tr>
</tbody>
</table>