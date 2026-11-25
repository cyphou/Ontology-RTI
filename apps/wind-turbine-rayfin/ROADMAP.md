# Wind Turbine Rayfin App — Roadmap

> Geo wind‑twin command center built on Fabric Rayfin (React 19 + Three.js + Vitest).
> Last updated: 2026‑11‑25

---

## Vision

An ontology‑grounded digital‑twin command center for multi‑site wind fleets: live 3D
geospatial monitoring, per‑turbine digital twins, forecasting, writeback to the Fabric
ontology, and natural‑language operations ("Ask Fabric IQ").

---

## ✅ Shipped (current build)

These are implemented capabilities, not a claim that every optional backend
integration is configured or validated in the deployed app.

| Area | Capability |
|------|------------|
| **Map view** | 3D geospatial multi‑site farm, auto‑orbit camera, canvas world map, raycaster turbine picking, status coloring |
| **Digital Twin view** | Single scaled‑up turbine scene, ontology entity panel, live signal meters, related dispatch notes, turbine picker (dropdown + prev/next) |
| **Zoom** | Mouse‑wheel + ＋/－/⟳ controls on map and twin scenes; zoom works while paused |
| **Analytics view** | Fleet KPIs, output by site, fleet health, top performers, average wind by site |
| **Operations view** | Telemetry detail, sparkline with forecast overlay (predicted value + confidence band), power forecast (linear regression), writeback form (acknowledge/setpoint/note) |
| **Guided demo script** | Header-level staged demo runner (Prepare story → Show evidence → Dispatch lead → AutoHeal) with a `Run all` button, per-step buttons, a `Step X of 4` badge, active-step highlighting, and a ~2s cadence between events |
| **Technician dispatch workflow** | WorkIQ-style responder ranking (skill/site/shift/on-call/load), skill-matched mock evidence, role/asset-aware persona + asset imagery, in-app technician card + separate browser popup, viewer-mode demo override so dispatch/escalation never blocks |
| **Dispatch quality tool** | Readiness scoring with READY/MISSING checklist (lead technician, evidence, priority, story content) surfaced before dispatch |
| **Mission challenge** | Mission Panel `actions` tab with readiness score/verdict, objective checklist (triage/order/escalation/drill), and one-click runbook actions |
| **Streamlined shell** | Decluttered header (single Demo Script block + live controls) and consolidated Operations/mission actions to reduce button overload |
| **Alerts view** | Active alarms/warnings list, acknowledge workflow persisted with who/when, show‑acknowledged toggle, unacknowledged badge on the nav rail, predictive anomaly watch |
| **Graph view** | Interactive ontology relationship graph (Fleet → Site → Turbine) with zoom, pan, hover edge‑tracing, status filter, and reset |
| **Forecasting** | Linear‑regression forecast with confidence bands, multi‑horizon (3/6/12), sparkline overlay |
| **Alarm automation** | Auto‑writes a `DispatchNote` the first time a turbine crosses into alarm (deduped per onset) |
| **Predictive work orders** | Raise a structured, tracked `MaintenanceOrder` from a turbine — suspected component + P1/P2/P3 priority derived from the anomaly escalation forecast, planned curtailment/downtime and projected energy impact pulled from the what‑if simulator; operator‑gated, fallback‑safe |
| **Deep‑linking** | `view` + `selectedId` encoded in the URL hash for shareable views |
| **Ask IQ** | Suggested questions and labeled local/operational fallback; optional separate Fabric Data Agent link; Power BI answers in this chat require an authenticated Fabric IQ gateway |
| **Ontology backend** | `WindSite` + `DispatchNote` + `SensorThreshold` + `MaintenanceOrder` + `TurbineDevice` entities, ensure‑sites bootstrap, dispatch note / work-order persistence, twin graph hierarchy persistence |
| **Twin graph authoring** | In-app Twin Graph Admin for backend edits (label/property/unit/note/camera vectors/order), with save/reset/add/delete actions and live scene refresh |
| **Shell** | Menu‑driven nav rail (with badges), KPI header strip, pause/resume, refresh interval, turbine detail modal |
| **Bundle** | Three.js split into its own cached chunk via `manualChunks` |
| **Quality** | 181 passing Vitest tests and a verified `build:fabric`; deployment target must be checked before publishing |

---

## 🔐 Priority: private Fabric deployment and delegated insights

### Baseline — 2026-11-25

- The current frontend was deployed to the existing private Wind app. Static
  hosting remains protected, and runtime settings were not changed.
- The local Rayfin deployment registry currently points to a different item in
  the target workspace. Do not run an unqualified `rayfin up` or
  `rayfin up staticapp deploy` until the intended item is explicitly verified.
  A full `rayfin up` also applies runtime settings and database migrations.
- A delegated model query returned 5 wind farms and 15 turbines. The latest
  sensor date was **2024-11-20**; this is historical demo data,
  not evidence of a current live feed. Telemetry remains simulated in the
  deployed build until source freshness is addressed.
- The Ask IQ UI has fallback behavior, but no authenticated Fabric IQ gateway
  is configured. A successful CLI or MCP query does not validate the app's
  browser SSO or a per-user gateway.
- The protected host returned 401 for an anonymous top-level request to
  `auth-redirect.html`. An authenticated callback and a delegated browser-to-
  gateway token have not been proven. Do not make the app public to bypass this.
  The report previously opened after manual Power BI sign-in; automatic SSO
  remains unverified.
- `WindTurbine-DataAgent` was published on this tenant's FT1 workspace against
  `WindTurbine Demo`. An MCP question returned 5 farms and 15 turbines, matching
  the model measures. This confirms the tested tenant, not general FT1 support:
  Microsoft documents paid F2+ or P1+ as the usual prerequisite.
- The deployed app is not connected to the agent. Its legacy Data Agent client
  does not implement the complete published MCP protocol or a delegated
  browser-to-gateway identity flow; do not put Fabric tokens in `VITE_*`.
- Ask IQ can optionally link to the agent's separate Fabric chat via
  `VITE_DATA_AGENT_WEB_URL`; access is governed by each user's Fabric
  permissions. This link is configured in the deployed Wind build, but its
  browser rendering still needs verification. It does not connect the in-app
  chat to the agent.

### Delivery order and acceptance gates

| Priority | Work | Done when |
|----------|------|-----------|
| **P0 — Safe releases** | Establish an isolated, repeatable Rayfin target for the existing Wind item; retain a verified rollback bundle and keep deployment metadata out of Git. | A dry run identifies the intended workspace and item, the build contains the correct app configuration, and a frontend-only release preserves protected hosting and runtime settings. |
| **P0 — Embedded authentication** | Validate the Rayfin Fabric handoff in the deployed app, including reload, session expiry and recovery. Investigate the previously observed portal loading state. | A signed-in user can open and reload the app reliably; an unauthorized user is denied; failures are visible without weakening private hosting. |
| **P1 — Delegated identity proof** | Prove a supported callback and browser-to-gateway user-token flow compatible with the protected app; validate the token's audience and correlate the user to the app session. | An authorized user obtains a delegated gateway session, mismatched or unauthorized identities are rejected, and token acquisition, expiry and recovery work without exposing credentials or making the app public. |
| **P1 — Trustworthy telemetry** | Connect a maintained telemetry source and semantic model; define the freshness objective with the data owner. Show source and last-update time, and explicitly label stale, historical or simulated data. | Current and stale fixtures exercise the UI, model results match the displayed fleet, and freshness is verified end to end before enabling the live path. |
| **P1 — Power BI report** | Validate the configured report embed with delegated user access and its actual workspace permissions. | An authorized user can open the report and an unauthorized user cannot; any sign-in or consent requirement is clearly surfaced. |
| **P2 — Fabric IQ** | Build and deploy an authenticated application gateway and orchestrator for the approved model. Validate the incoming user identity and use delegated OAuth for Fabric IQ; never place tokens in `VITE_*` settings. | Two users with different permissions receive appropriately scoped answers with source evidence; denied, expired and unavailable states are tested. |
| **P2 — Wind Data Agent** | Connect the published Wind agent through an authenticated gateway implementing the published MCP protocol and delegated user identity. | The agent answers from the intended model and the app preserves each caller's permissions end to end. |
| **P3 — Work IQ (optional)** | Define the business scenario and allowed operations before enabling a separate gateway. Review tenant policy, administrator consent and the permission's read/write scope. | Security and business owners explicitly approve the scope, and tests demonstrate permitted actions and denied operations. |
| **P3 — Operations** | Add release health checks, telemetry freshness monitoring, accessible error states and a tested rollback procedure. | A release checklist records target, build, auth, data, report and gateway checks; rollback is rehearsed without database changes. |

Safe targeting precedes every release. Embedded authentication is a prerequisite
for validating user-specific data and insights; telemetry and report validation
can then proceed in parallel. Fabric IQ and optional Work IQ require the delegated
identity proof plus their own gateway and consent decisions: a Rayfin session is
not itself a downstream access token.

---

## 🔜 Near term (next 1–2 iterations)

### Demo & storytelling
- [x] **Jury/demo run report** — `Export Report` in the Mission Panel builds a per-run Mission Report (JSON) via the pure `buildMissionReport` helper, capturing turbine/site/component/priority, responder, dispatch-quality and challenge scores, scripted step events with timestamps, total run duration, and outcome. Unit-tested (127 tests total).
- [x] **SLA countdown visual** — the Operations SLA panel now shows a countdown ring with elapsed-% and color-coded urgency (on track / warning / critical / breached) driven by the pure `slaUrgency` helper, plus the regional-escalation prompt at breach. Unit-tested (132 tests total).
- [x] **Scripted narration overlay** — a bottom-center caption layer narrates each demo-script step (title + jury-facing caption + `Step X of N` progress) via the pure `demoNarration` helper; shows during auto-play and manual steps with a dismiss control. Unit-tested (134 tests total).

### Platform
- [~] **Fabric IQ (Power BI) web integration** — The UI supports an authenticated `VITE_FABRIC_IQ_URL` gateway and labeled fallbacks; the gateway and delegated end-to-end flow still need deployment and validation.
- [~] **Persisted timeseries history** — The query path exists, but a fresh source, freshness labeling and deployed browser validation are still required before describing telemetry as live.
- [x] **Twin signal thresholds from ontology** — drive Meter warn/alarm bounds from ontology property metadata instead of hardcoded constants.
- [x] **Reliable 3D scene loading** — bundle scene code with the app entry to avoid on-demand scene chunk failures; Three.js remains a separate cached startup chunk.
- [x] **Alarm log & acknowledgement workflow** — active alarms list with persisted ack state (who/when) + auto `DispatchNote` on alarm onset.
- [x] **URL/state deep‑linking** — `view` + `selectedId` encoded in the URL for shareable views.

## � Next phase (M6 — Operationalize the demo experience)

> M5 (Demo-ready) is fully shipped. M6 turns the guided storytelling into repeatable,
> shareable, cross-domain operational value.

### Portability
- [x] **Extract the demo engine** — the pure demo/challenge/SLA/narration helpers (`buildMissionChallenge`, `buildMissionReport`, `slaUrgency`, `demoNarration`) plus their types now live in a shared, React-free `services/demo-experience.service.ts` with its own spec; `App.tsx` imports and re-exports them so Solar and Refinery can reuse the engine without copy/paste.
- [x] **Domain-agnostic demo manifest** — a typed `DomainDemoManifest` (entity/asset nouns, components, responder roles, evidence labels, and per-step narration) now drives the guided walkthrough via `narrateStep(manifest, step)`; `WIND_DEMO_MANIFEST` is the Wind default and `demoNarration` delegates to it, so Solar/Refinery only need to supply their own manifest. Unit-tested (137 tests total).

### Operational depth
- [x] **Run history & replay** — Mission Reports are persisted to `localStorage` (capped at 10) on export and at auto-run completion via the pure `pushMissionRun`/`summarizeMissionRun` helpers; the Mission Panel shows a recent-runs list, and selecting an entry re-focuses that turbine with a read-only replay summary. Unit-tested (144 tests total).
- [x] **Escalation timeline** — a compact vertical dispatch → manager → regional timeline in the Operations SLA panel with done/current/pending states, SLA-breach notes, and urgency-colored markers, driven by the pure `buildEscalationTimeline` helper. Unit-tested (141 tests total).
- [x] **Responder availability board** — a compact roster strip above the Operations responder list shows in-scope count, on-call and free counts, and the day/swing/night distribution, re-rolling live as shift/on-call filters change, via the pure `summarizeResponderAvailability` helper. Unit-tested (149 tests total).

### Trust & polish
- [x] **A11y pass on new surfaces** — the Demo Script popover is a labelled `role="dialog"` (Escape + click-scrim to close, `aria-haspopup`/`aria-expanded` on the trigger), the narration overlay is an `aria-live="polite"` status region, and the SLA ring exposes a screen-reader group label with priority, urgency, and elapsed-%.
- [x] **Snapshot/report parity tests** — parity tests lock the exported Mission Report field set and its deterministic field mapping (ignoring the timestamp), plus the run-summary shape, so future changes to the report structure are caught. Unit-tested (147 tests total).

## �🟡 Mid term

- [x] **Relationship graph view** — interactive ontology graph (turbine → site → fleet) with zoom/pan/hover/filter.
- [x] **Forecast confidence + multi‑horizon** — confidence bands and selectable 3/6/12‑tick horizons.
- [x] **Selectable history windows** — 1h / 6h / 24h sparkline and forecast context for live and fallback history.
- [x] **Role‑based writeback** — operator vs viewer permissions on dispatch/setpoint actions.
- [x] **Per‑site drill‑down dashboard** — site‑scoped KPIs and turbine grid.
- [x] **Mobile / responsive layout** — collapsible nav rail and stacked panels.

## 🟢 Long term

- [x] **Anomaly detection** — predictive anomaly watch + auto‑logging, plus slope‑based escalation forecast (rising/falling trend + ETA‑to‑alarm) from a rolling anomaly‑score window.
- [x] **Teams proactive alerts** — fallback-safe incoming-webhook seam posts a MessageCard on alarm onset when `VITE_TEAMS_WEBHOOK_URL` is set (no-op otherwise).
- [~] **Multi‑ontology / domain switch** — reuse the shell for the other accelerator domains (Solar, Manufacturing, etc.). Scaffolder `apps/tools/scaffold-domain-app.mjs` stamps a new domain app from a template via a tested domain manifest; per-domain scene/telemetry authored on top.
- [x] **Scenario / what‑if simulator** — model curtailment and maintenance windows against forecast output.

## 🔶 Next phase (M4 — Multi-domain shell)

> M6 is fully shipped. M4 now reuses the shared demo engine across accelerator domains.

- [x] **Domain manifest registry** — `DEMO_MANIFESTS` registers `wind-turbine`, `solar-farm`, and `oil-gas-refinery` manifests with a `getDemoManifest(domainId)` lookup (Wind fallback); each domain supplies its own nouns/components/responder roles/evidence/step narration, and the shared engine drives the guided script unchanged. Unit-tested (152 tests total).
- [ ] **Port the demo engine to Solar** — copy `demo-experience.service.ts` into `solar-france-rayfin` (default `SOLAR_DEMO_MANIFEST`) and wire the Demo Script popover + mission challenge into the Solar `App.tsx`.
- [ ] **Port the demo engine to Refinery** — same for `refinery-worldwide-rayfin` with `REFINERY_DEMO_MANIFEST`.

---

## Cross‑cutting / tech debt

- [~] Expand test coverage beyond render smoke test (scene helpers, forecast math, filter logic). App logic suite now includes mission challenge scoring and dispatch flow helper coverage (124 tests total).
- [x] Extract Three.js scene logic from `App.tsx` into dedicated modules as it grows.
- [x] Add error boundaries around the 3D canvases.
- [x] Accessibility pass (keyboard nav, ARIA on nav rail and controls).

---

## Milestones

| Milestone | Goal | Exit criteria |
|-----------|------|---------------|
| **M1 — Real data** | Live persisted telemetry | Sparklines/forecasts use stored readings; no seeded data |
| **M2 — Ops workflow** | Closed‑loop alarms | Alarm list + ack + writeback fully wired to ontology |
| **M3 — Insight** | Relationship + anomaly | Graph view + early‑warning anomaly signals |
| **M4 — Scale** | Multi‑domain shell | Shell reused for ≥2 accelerator domains |
| **M5 — Demo-ready** | Guided challenge storytelling | Staged demo script + technician dispatch + mission challenge, with an exportable run report and SLA countdown |
| **M6 — Operationalize** | Reusable, shareable demo experience | Demo engine extracted to a shared module + data-driven domain manifest + run history/replay |
