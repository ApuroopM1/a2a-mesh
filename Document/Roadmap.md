# A2A Mesh — Roadmap & Progress Tracker

Tracked against **Platform Bible v2.1**. Two views: build progress (Five Pillars + Component Map) and go-to-market (Sandbox Pilot Path).

Status legend: ✅ built & verified · 🟡 partial / minimal · ⬜ not started · 🎯 next up

_Last updated: 2026-07-09 (end of build session)_

---

## 1. Build Progress — The Five Pillars

| Pillar | Bible tag | Actual status | Evidence |
|---|---|---|---|
| **P1 — Execution Ledger** | IN BUILD | ✅ **BUILT + VERIFIED** | SHA-256 content-hash chain, independent verifier 10/10 green, tamper-evident, timestamp-normalized |
| **P2 — State Management** | IN BUILD | 🟡 **MINIMAL BUILT** | Plan persistence + checkpoint + resume; crash-recovery proven (~1s rehydrate) |
| **P3 — Recovery & Replay (keystone)** | IN BUILD | ✅ **CORE BUILT** | Saga rollback (100%/0 orphans) · state replay · model-I/O replay (deterministic, $0 stub) |
| **P4 — Policy & Governance** | BUILT (basic) | ✅ **BUILT (basic)** | Inline gate, shadow mode, decision store |
| **P5 — Reliability Control Plane** | IN BUILD | ⬜ **NOT BUILT** | Public stats only; operator console / forensics UI not built |

---

## 2. Build Progress — Component & Status Map (Bible §3.2)

| Component | Pillar | Bible tag | Actual status | Notes |
|---|---|---|---|---|
| Proxy Engine (enforce+capture) | P4/P1 | BUILT / IN BUILD (coord hook) | ✅ BUILT | Coordinator hook works via `/event` auto-compensate wrapper |
| Snapshot Store | P1/P2 | IN BUILD | 🟡 PARTIAL | Content-addressing BUILT (hash chain); signed snapshots ⬜ |
| Coordinator Workers | P3 | IN BUILD | 🟡 PARTIAL | Saga ✅ (chaos-tested); 2PC/hybrid ⬜ |
| Replay Store | P3 | IN BUILD | 🟡 PARTIAL | State replay ✅ + model-I/O replay ✅; auto-wire into workflow ⬜, real-LLM swap optional |
| Route Service | P3/P5 | IN BUILD | ⬜ NOT | Plans/comp-maps stored inline as ledger events; no versioned route service |
| Policy Service | P4 | BUILT (basic) / DESIGN (CEL) | 🟡 PARTIAL | Basic ✅; CEL compilation ⬜ |
| Audit Service | P1/P5 | DESIGN | ⬜ NOT | Signing + regulator packages not started |
| Public Stats / Dashboard | P5 | BUILT | ✅ BUILT | Sanitized aggregate stats |
| Schema Translator | P4/IV | DESIGN | ⬜ NOT | Bidirectional A2A↔framework mapping |

---

## 3. Build Progress — Bible Roadmap Versions (Part VI, §21)

### V1 — Enforce & Coordinate  🟡 ~90% (code)
_Gating proof: Chaos Testbed passes; sandbox pilot shows a real rollback._

- [x] Policy gate — ✅ BUILT
- [x] Saga coordinator — ✅ BUILT (100% rollback, 0 orphans)
- [x] Basic replay — ✅ BUILT (state + model-I/O)
- [ ] CEL-lite — ⬜ **🎯 the one remaining V1 code item**
- [x] Chaos Testbed passes — ✅

### V2 — Interoperate & Prove  🟡 barely started
_Gating proof: auditor accepts a package; cross-vendor workload in prod._

- [ ] Checkpoint/modified replay — 🟡 PARTIAL (checkpoint/resume minimal done; modified-mode ⬜)
- [ ] Schema translation — ⬜
- [ ] 2PC / hybrid coordination — ⬜
- [ ] Audit packages (signed) — ⬜
- [ ] Full CEL — ⬜

### V3 — Scale & Federate  ⬜ not started
_Gating proof: 15ms P99 under load; federated txn with dual-side lineage._

- [ ] Rust data plane — ⬜
- [ ] Cross-org federation — ⬜
- [ ] Drift detection — ⬜
- [ ] FedRAMP track — ⬜

---

## 4. Go-to-Market — The Sandbox Pilot Path (Bible §22)

| Stage | What must be true | Status |
|---|---|---|
| **Pre-pilot** | Saga coordinator built; Chaos Testbed passes locally (100% rollback, 0 orphans) | ✅ **DONE** |
| **Deploy** | Mesh stood up in partner's sandbox via Terraform; their agents routed through it | ⬜ 🎯 next frontier |
| **Demonstrate** | A real cross-cloud transaction fails and compensates cleanly, visibly, in their env | ⬜ |
| **Measure** | MTTR reduction, debug-token savings, audit-prep time vs. their baseline | ⬜ |
| **Decide** | Partner attests value; basis for broader rollout or reference | ⬜ |

**Honest read:** the engineering of V1 is essentially done and the **Pre-pilot bar is cleared**. The gap now is a *different kind of work* — deployability (Terraform packaging), getting into a partner sandbox, and making it genuinely cross-cloud. The Bible is explicit: the pilot tests working software, not the document.

---

## 5. What's Next (priority order)

1. **🎯 Update the Bible's status tags** — P1/P2/P3 all moved; doc currently understates progress.
2. **🎯 Close V1** — CEL-lite is the single remaining V1 code item.
3. **Advance pilot path Pre-pilot → Deploy** — Terraform packaging + route (even simulated) cross-cloud agents through the mesh. This unblocks "Demonstrate," where pilot value shows.
4. **Optional polish** — auto-wire `model_call` into a live workflow step; real-LLM swap (one line, ~cents, whenever needed).
5. **Non-code, high-leverage** — fold verifiable ledger + crash recovery + deterministic replay into live job applications / interview material.

---

## Session log

- **2026-07-09** — Finished & verified P1 (hash chain, 10/10). Fixed two real bugs caught by the verifier (timestamp serialization; coordinator overwrite). Hardened chaos-test lifecycle (port pre-check, readiness poll, teardown). Built P2 minimal (plan/checkpoint/resume + crash-recovery proof). Built P3 model-I/O replay (deterministic, $0 stub). All committed.