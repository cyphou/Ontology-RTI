
# Wind Turbine Rayfin App

The app opens on **Vision Vent**, a sky-blue overview of fleet wind speed, power
output and turbine health, with quick links to the Power BI report, fleet
report, 3D map and Ask Fabric IQ.
The same sky-blue, white and navy palette is used across the app; status colors
remain green, amber and red, and the 3D scenes retain their dark backgrounds.
**Fleet Report** is an interactive, Power BI Desktop-inspired web page: filter
the current telemetry snapshot by wind farm or turbine status, select a farm in
the output chart, or open a turbine's digital twin from the readings table.
Both views label the source as Fabric telemetry or simulated telemetry. The web
report is separate from the Power BI report artifact.
The **Power BI** navigation view can embed a configured report using the viewer's
Power BI session and preserving report permissions and row-level security. Set
`VITE_POWERBI_REPORT_ID` and `VITE_POWERBI_WORKSPACE_ID` in an ignored local
`.env` file, and optionally `VITE_POWERBI_EMBED_HOST` and
`VITE_POWERBI_EMBED_CONFIG` for the report's environment. These values are
visible in the built client and must not contain credentials. The Fabric app
session is not a Power BI access token: automatic authentication can still
require a separate sign-in, especially when browser cookies are restricted.

<p align="center">
   <img src="https://img.shields.io/badge/Microsoft%20Fabric-742774?style=for-the-badge&logo=microsoftfabric&logoColor=white" alt="Microsoft Fabric"/>
   <img src="https://img.shields.io/badge/Rayfin-Fabric%20Apps-0078D4?style=for-the-badge" alt="Rayfin"/>
   <img src="https://img.shields.io/badge/Industry-Wind%20Turbine-22c55e?style=for-the-badge" alt="Wind Turbine"/>
   <img src="https://img.shields.io/badge/Status-Hackathon%20Ready-0ea5e9?style=for-the-badge" alt="Hackathon Ready"/>
</p>

<p align="center">
   <img src="https://img.shields.io/badge/3D-Digital%20Twin-111827?style=flat-square" alt="3D Digital Twin"/>
   <img src="https://img.shields.io/badge/Telemetry-Live%20or%20Simulated-111827?style=flat-square" alt="Telemetry"/>
   <img src="https://img.shields.io/badge/AI-Ask%20Fabric%20IQ-111827?style=flat-square" alt="AI"/>
   <img src="https://img.shields.io/badge/Export-Mission%20Report%20JSON-111827?style=flat-square" alt="Mission Report"/>
</p>

<p align="center">
   <b>Geo Wind Twin Command Center</b> — an ontology-inspired, 3D digital-twin command center for
   multi-site wind fleets, built on <b>Microsoft Fabric</b> + <b>Rayfin</b>, and <b>fallback-safe by design</b>.
</p>

<p align="center">
   <img src="https://img.shields.io/badge/React-19-61DAFB?style=flat-square&logo=react&logoColor=white" alt="React 19"/>
   <img src="https://img.shields.io/badge/Vite-646CFF?style=flat-square&logo=vite&logoColor=white" alt="Vite"/>
   <img src="https://img.shields.io/badge/TypeScript-3178C6?style=flat-square&logo=typescript&logoColor=white" alt="TypeScript"/>
   <img src="https://img.shields.io/badge/Three.js-000000?style=flat-square&logo=threedotjs&logoColor=white" alt="Three.js"/>
   <img src="https://img.shields.io/badge/Vitest-6E9F18?style=flat-square&logo=vitest&logoColor=white" alt="Vitest"/>
</p>

<p align="center">
   🎥 <a href="Rayfin-Windturbine-AutoDemo.mp4"><b>Auto-demo video</b></a>
   &nbsp;·&nbsp;
   📊 <a href="Fabric-Rayfin-Wind-Turbine.pptx"><b>Explainer deck (PPTX)</b></a>


<table>
<tr><td>🏷️ <b>Stack</b></td><td>React 19 · Vite · TypeScript · Three.js · Vitest</td></tr>
<tr><td>🧩 <b>Backend</b></td><td>Microsoft Fabric — RTI (Eventhouse/KQL) · Semantic Model · Ontology + Graph · Data Agent</td></tr>
<tr><td>✅ <b>Tests</b></td><td>155 Vitest specs · deterministic mission/telemetry helpers</td></tr>
<tr><td>🛟 <b>Runtime</b></td><td>Fallback-safe — live telemetry <b>or</b> synthetic simulation</td></tr>
<tr><td>🎬 <b>Demo</b></td><td>8-step guided walkthrough (~92s) with mission-report export</td></tr>
</table>

---

## ✨ Highlights

<table>
<tr>
<td width="50%">

### 🗺️ Live fleet map
Multi-site **3D geospatial** map with turbine-level status, selection, and status-aware filtering across every wind corridor.

</td>
<td width="50%">

### 🌀 Digital twin
Per-turbine **component → device** diagnostics in an interactive Three.js scene, with a persisted device graph and in-app editor.

</td>
</tr>
<tr>
<td>

### 🕸️ Ontology graph
Trace **asset topology and dependencies** (Fleet → Site → Turbine → Component → Device) to confirm the probable cause.

</td>
<td>

### 🛠️ Guided dispatch
Match the **best technician** on skills, site and load, raise a tracked work order, and close the loop — with SLA + escalation.

</td>
</tr>
<tr>
<td>

### 🤖 Ask Fabric IQ
Ask natural-language questions through a configured Power BI gateway, or use a
clearly labeled operational fallback when the gateway is unavailable.

</td>
<td>

### 📊 Analytics & report
Output **trends, deltas and the power curve**, plus an exportable **mission report** (JSON) with a full incident timeline.

</td>
</tr>
<tr>
<td colspan="2">

### 🛟 Fallback-safe by design
Runs on a **synthetic telemetry generator** and a local engine when Fabric
connections are unavailable. A configured semantic-model alias can supply
telemetry; freshness depends on the source and its ingestion pipeline.

</td>
</tr>
</table>

> [!NOTE]
> **What is Rayfin?** Rayfin is Microsoft Fabric's framework for building full **web apps** —
> not just report tiles — that are **hosted natively inside the Fabric shell**. This app is a
> React 19 + Vite + Three.js SPA, **provisioned and deployed by the `rayfin` CLI**, and wired to
> Fabric data through a `postMessage` **host bridge**. The same code runs locally for dev and
> inside the Fabric portal, and stays **fallback-safe** when no connection is configured.

**How Rayfin powers this app**

| 🧩 Rayfin capability | 🌀 How the Wind Turbine app uses it |
|---|---|
| **Native Fabric hosting** | Renders the full 3D Three.js command center *inside* the Fabric shell — a real SPA, not a tile |
| **`rayfin` CLI provisioning** | Writes workspace / item / tenant IDs into `.env.local` so the app finds its workspace |
| **`postMessage` host bridge** | `getFabricClient()` queries a configured semantic model; Fabric IQ requires a separate authenticated gateway |
| **One-command deploy** | `rayfin up` builds and ships the static app to the Fabric workspace |
| **Fallback-safe scaffolding** | Cleanly degrades to synthetic telemetry + a local engine when connections are unset — demos never break |
| **Reusable app template** | The same shell + demo engine power the Solar and Refinery variants from per-domain manifests |

## 📚 Table of contents

- 🏁 [Hackathon Snapshot](#hackathon-snapshot)
- 🔌 [Fabric connectivity](#fabric-connectivity)
- 🧰 [Prerequisites](#prerequisites)
- 🚀 [Getting started](#getting-started)
- 🎬 [Guided demo script](#guided-demo-script)
- ⚙️ [Enabling real Fabric data](#enabling-real-fabric-data)
- 🔗 [Related](#related)

## Hackathon Snapshot

### 🎯 Problem Statement
Wind-farm operations teams often monitor telemetry, alarms, and maintenance context across disconnected tools, causing slower triage and inconsistent dispatch decisions.

### 👥 Target User
- Wind operations controller (NOC / dispatch)
- Site technicians and reliability engineers
- Field teams and customers evaluating reusable Rayfin templates

### 🛠️ What We Built
- Live multi-site 3D fleet map
- Turbine-level digital twin diagnostics
- Guided incident triage and dispatch actions
- Mission report export for evidence and handoff
- Ask Fabric IQ natural-language assistant
- Fallback-safe simulation mode when live Fabric wiring is unavailable

### 🔌 Reusable Fabric Connections (Across Apps)
This pattern is reusable beyond Wind Turbine. Rayfin apps can be connected to:
- Real-Time Intelligence (RTI) — Eventhouse/KQL as the telemetry backend for live and near-real-time signals
- Ontology + Graph model as the backbone for the digital twin (asset topology, component/device relationships)
- A Fabric Data Agent endpoint for optional Q&A, separate from Fabric IQ
- Semantic Models for live telemetry aggregation and KPI querying
- Ontology-backed entities for writeback workflows (notes, dispatch, configuration)

Other industry variants already exist, showing the pattern generalizes across domains:
- Oil & Gas / Refinery: [refinery-worldwide-rayfin](../refinery-worldwide-rayfin/README.md)
- Solar: [solar-france-rayfin](../solar-france-rayfin/README.md)

### Solution Architecture

```mermaid
flowchart LR
      U["👤 Operator"] --> A["🧭 Geo Wind Twin<br/>Command Center"]
      A --> M["🗺️ 3D Fleet Map"]
      A --> T["🌀 Digital Twin"]
      A --> P["🚨 Mission Panel"]
      A --> Q["🤖 Ask Fabric IQ"]

      subgraph Fabric["☁️ Microsoft Fabric"]
         H["🔌 Host Bridge"]
         S["📊 Semantic Model"]
         I["🤖 Fabric IQ MCP"]
         D["💬 Data Agent"]
         B["🗄️ Rayfin app data"]
      end

      A --> H
      H --> S
      A --> B
      Q --> GW["🔐 Fabric IQ gateway · delegated OAuth"]
      GW --> I
      I --> S
      Q -. optional .-> DG["🔐 Data Agent gateway"]
      DG -.-> D

      subgraph Fallback["🛟 Fallback-safe"]
         G["🎲 Synthetic Telemetry"]
         L["🧮 Local Offline Engine"]
      end

      A --> G
      Q --> L

      style U fill:#334155,color:#fff,stroke:#334155
      style A fill:#0EA5B7,color:#fff,stroke:#0EA5B7
      style M fill:#1E2A38,color:#E7EDF5,stroke:#22D3EE
      style T fill:#1E2A38,color:#E7EDF5,stroke:#2DD4BF
      style P fill:#1E2A38,color:#E7EDF5,stroke:#FB7185
      style Q fill:#1E2A38,color:#E7EDF5,stroke:#FBBF24
      style H fill:#742774,color:#fff,stroke:#742774
      style S fill:#0f2230,color:#E7EDF5,stroke:#2DD4BF
      style I fill:#0f2230,color:#E7EDF5,stroke:#34D399
      style D fill:#0f2230,color:#E7EDF5,stroke:#FBBF24
      style B fill:#0f2230,color:#E7EDF5,stroke:#FB7185
      style GW fill:#0f2230,color:#E7EDF5,stroke:#FBBF24
      style DG fill:#0f2230,color:#E7EDF5,stroke:#FBBF24
      style G fill:#14251c,color:#E7EDF5,stroke:#34D399
      style L fill:#14251c,color:#E7EDF5,stroke:#34D399
```

### Demo Flow

```mermaid
flowchart TD
      A["📦 npm install"] --> B["▶️ npm run dev"]
      B --> C{"🔌 Fabric vars set?"}
      C -->|Yes| D["📡 Live telemetry + agent"]
      C -->|No| E["🎲 Simulation mode"]
      D --> F["🎬 Run guided demo"]
      E --> F
      F --> G["📄 Export mission report JSON"]

      style A fill:#4B8BBE,color:#fff,stroke:#4B8BBE
      style B fill:#4B8BBE,color:#fff,stroke:#4B8BBE
      style C fill:#742774,color:#fff,stroke:#742774
      style D fill:#0EA5B7,color:#fff,stroke:#0EA5B7
      style E fill:#3f2d14,color:#FBBF24,stroke:#FBBF24
      style F fill:#0EA5B7,color:#fff,stroke:#0EA5B7
      style G fill:#14251c,color:#34D399,stroke:#34D399
```

### Use-case strength & impact

When incidents spike, an operator must identify the highest-risk turbine, understand the
probable cause, and dispatch the right response. This app prioritizes risky assets on a
status-aware map and mission panel, exposes turbine-level context through the digital twin,
guides triage → dispatch, and produces a mission report for handoff.

- **Faster time-to-triage** for critical alarms
- **More consistent first-response** decisions
- **Better cross-team communication** through exportable run reports

### Reusability & quality

- Reusable **industry-template pattern** for Rayfin — config-driven wiring via environment variables, working both online (Fabric-connected) and offline (simulation).
- Sibling variants prove the pattern generalizes: [refinery-worldwide-rayfin](../refinery-worldwide-rayfin/README.md) and [solar-france-rayfin](../solar-france-rayfin/README.md).
- **Quality signals**: unit tests for mission logic and telemetry services, deterministic scoring/reporting helpers, explicit source labeling for trust, and a fallback path that prevents demo breakage.

### Uniqueness

- Geospatial fleet awareness **and** turbine-level twin diagnostics in one app.
- Mission-style **guided storytelling** for operational incident scenarios.
- Exportable, structured **run evidence** (mission report) for reproducible demos.
- A **persistent device graph** bridging the visual twin and operational metadata.

### Product feedback (Rayfin / Fabric)

- **Worked well**: fast iteration with the Rayfin app structure; clean separation of host integration vs. local dev; strong composability of telemetry and AI answer surfaces.
- **Gaps**: connection-wiring discoverability, live-data handshake diagnostics, and more mission-based UX starter patterns.
- **Suggestions**: a first-run connection wizard, standardized telemetry-source health badges, and packaged incident-response template blocks (panel, scoring, reporting).

### Submission

- **Repository**: https://github.com/cyphou/Ontology-RTI
- **App folder**: `apps/wind-turbine-rayfin` · **Final branch**: `main`
- **Checklist**: public repo ✓ · app on `main` ✓ · problem, target user & architecture documented ✓ · implementation explained ✓

> A standalone, printable submission version is also available in [README_HACKATHON.md](README_HACKATHON.md).

> **Geo Wind Twin Command Center** — an ontology-inspired, 3D digital-twin command center
> for multi-site wind turbine fleets, built on Fabric Rayfin
> (React 19 + Vite + Three.js + Vitest).

This app visualizes turbine telemetry on a 3D geospatial map, exposes per-turbine
digital twins, forecasts power output, stores operational notes in the Rayfin app backend,
and offers natural-language questions ("Ask Fabric IQ"). With no Fabric connection
configured it uses synthetic telemetry. Fabric IQ answers require a separate gateway.

The twin view now also persists its second-level component -> device graph in the
Fabric backend (`TurbineDevice`) and loads it at runtime, while still falling back to
the bundled defaults if the backend is unavailable.

The app also includes a Twin Graph Admin panel in the twin sidebar so operators can
edit persisted device metadata (labels, properties, notes, camera vectors, zoom/order),
save/reset changes, add sibling devices, and delete nodes with live scene refresh.

See [ROADMAP.md](ROADMAP.md) for shipped capabilities and the forward plan, and
[AGENTS.md](AGENTS.md) for build/agent guidance.


## Fabric connectivity

The app uses Rayfin for Fabric data connections and an optional application
gateway for Power BI questions:

| Seam | Files | Activation | Fallback when unset |
|------|-------|------------|---------------------|
| **Fabric host + client** | `src/lib/fabric-client.ts`, `src/fabric.generated.ts`, `fabric.yaml` | Provisioned by `rayfin` (workspace / item / tenant IDs land in `.env.local`); `getFabricClient()` proxies to the Fabric host via `postMessage` | Client no-ops locally |
| **Telemetry** | `src/services/live-telemetry.service.ts` | Register a semantic-model alias in `fabric.yaml` and set `VITE_LIVE_TELEMETRY_MODEL` to that alias; freshness depends on the source | Synthetic `buildFarm()` generator |
| **Fabric IQ (Power BI)** | [Shared gateway client](../shared/fabric-iq.ts) | Set `VITE_FABRIC_IQ_URL` to the authenticated Wind route | Existing Data Agent or operational engine when not configured |
| **Fabric Data Agent** | `src/services/data-agent.service.ts` | Legacy gateway integration; not configured for the current Wind deployment | Rayfin app-data engine, then local engine |

The header badge and answer footers label the active source honestly
(`Fabric IQ · Power BI` / `Fabric Data Agent (live)` / `Rayfin operational fallback` /
`Local engine (offline)`). The snapshot is labeled **simulated** whenever a usable
Fabric telemetry snapshot is unavailable. The Rayfin fallback does not query a Fabric
Ontology; deterministic fallback answers do not claim a confidence percentage.

> `fabric.yaml` and `src/fabric.generated.ts` are intentionally empty stubs until a real
> semantic-model connection is wired — this is by design, not a missing step. The Rayfin
> host IDs in `.env.local` are what connect the running app to its Fabric workspace.


## Prerequisites

1. **Node.js (v22)**: Download and install from https://nodejs.org/dist/v22.22.2/node-v22.22.2-x64.msi
2. **GitHub Copilot CLI**: Refer to https://github.com/github/copilot-cli
3. **Azure CLI**: Install from https://learn.microsoft.com/en-us/cli/azure/install-azure-cli?view=azure-cli-latest. After installation, run `az login` to sign in to your Azure account.


## Getting started

> [!TIP]
> New here? Run `npm install && npm run dev`, open the app, then click **▶ Demo → Run all**
> for a ~92s guided tour — **no Fabric wiring required** (it runs on synthetic telemetry).

1. **Install dependencies**: `npm install`
2. **Provision / refresh the Fabric host** (optional for local dev): `rayfin env` writes the
   workspace / item / tenant IDs into `.env.local`.
3. **Run the app**: `npm run dev`, then open http://localhost:5173.
4. **Run the tests**: `npm test` (Vitest).
5. **Build for Fabric**: `npm run build:fabric`.
6. **Deploy**: first verify the workspace and item recorded for this project.
   Preview with `rayfin up --dry-run --workspace-id <workspace-id> --item-name <item-name>`.
   A full `rayfin up` also changes runtime settings and applies database
   migrations. `rayfin up staticapp deploy` uses the active recorded deployment
   and can update redirect/auth settings if the host changes; do not run it if
   that record points to another item. Keep hosting protected and see
   [ROADMAP.md](ROADMAP.md) for the current release and authentication gates.
7. **Open the Fabric shell**: open the artifact in the Fabric portal and append
   `&devUri=http://localhost:5173` to preview local changes inside the host.


## Guided demo script

The app ships a **guided demo** that walks one live incident end to end — from detection
to resolution — so a jury or customer can follow the full story without knowing the UI.

### How to run it

- Click **▶ Demo** in the header to open the demo controls, then:
  - **Run all** — plays the whole scripted walkthrough automatically.
  - **Run step** — runs the current step only; use **◀ / ▶** (or the **←/→** arrow keys) to move between steps, **Enter** to run.
- It is **fallback-safe**: the script runs identically in simulation mode (no Fabric wiring),
  driving synthetic telemetry and the local offline engine.

### Pacing

Each page dwells for **~10s**, with a **~5s** pause before the in-page action fires
(e.g. applying a filter, clicking the rotor), so the audience can read the context first.

### The eight steps

| # | Step | 👁 See | 🖱 Action |
|---|------|--------|-----------|
| 1 | **Frame the incident** | Incident summary — turbine, probable component, priority, lead technician | Auto-frames the top incident on the map |
| 2 | **Locate on the map** | The affected wind site and its turbines | Applies the site filter to zoom in |
| 3 | **Digital twin** | The 3D turbine — rotor blades and pitch signals | Clicks the rotor, then the pitch-control device |
| 4 | **Ontology graph** | The incident node with its component & device branches | Clicks through the related graph nodes |
| 5 | **Dispatch** | The best-matched technician and dispatch popup | Raises and assigns the work order |
| 6 | **Field support** | Field-support status and the closed maintenance loop | Calls field support and closes the loop |
| 7 | **Ask Fabric IQ** | The answer, its source, and the fleet-health snapshot | Uses the configured gateway or a labeled fallback |
| 8 | **Analytics & report** | Output trends, deltas and the wind-power curve | Opens the mission report |

Throughout, a **narration banner** shows the step title, an end-to-end caption on step 1,
a progress bar, and per-step **See / Action** cues. The finale opens a **mission report
modal** (verdict, dispatch quality, timeline of every step) with a **Download JSON** export.

### Reusable & domain-agnostic

The script is **data-driven** from a per-domain manifest, so the same engine powers the
Solar and Refinery apps with their own nouns and evidence:

- Step order, narration, and See/Action cues: `src/services/demo-experience.service.ts`
  (`WIND_DEMO_MANIFEST`, `SOLAR_DEMO_MANIFEST`, `REFINERY_DEMO_MANIFEST`, `DEMO_STEP_ORDER`).
- Auto-run + step-by-step orchestration and the mission report: `src/App.tsx`
  (`handleAutoRunDemo`, `demoScriptSteps`, `handleOpenMissionReport`).


## Enabling real Fabric data

Register a semantic-model connection in `fabric.yaml` with `npx fabric-app-data add`,
regenerate `src/fabric.generated.ts`, and set the variables at build time (for
example in `.env`, which is gitignored):

```dotenv
# Real turbine telemetry from the deployed WindTurbine semantic model
VITE_LIVE_TELEMETRY_MODEL=<semantic-model-alias>

# Preferred: authenticated Power BI Fabric IQ application gateway
VITE_FABRIC_IQ_URL=/api/fabric-iq/wind

# Optional: authenticated Microsoft 365 Work IQ application gateway
VITE_WORK_IQ_URL=/api/work-iq/wind
```

The app sends `POST {"question":"..."}` with the user's session credentials. The
gateway should respond with `{"answer":"...","evidence":["Wind fleet report · date range"]}`.
Prefer a same-origin route; the gateway is configured separately and is not deployed
by the app. Do not point this setting at a raw MCP URL or place secrets in `VITE_`
variables. The server must authenticate callers and bind the route to an approved
Wind Power BI report or model, preserving caller permissions. For report questions,
the Fabric IQ workflow uses the report filters and linked model, prioritizes verified
answers, and cites the source and time scope. A Fabric Data Agent and an Ontology
Agent are separate surfaces, not substitutes for the Power BI query tools.

For a standalone synthetic preview, set `VITE_LOCAL_DEMO_MODE=true` and run the Vite
development server. This explicitly skips the embedded-auth gate, disables live
telemetry and remote Ask requests, and displays a local-demo notice. The flag is
honored only by the development server; production builds continue to require Fabric
authentication.

The gateway must run an AI agent that orchestrates the Fabric IQ MCP tools;
Fabric IQ MCP does not provide a natural-language answer endpoint. It requires
delegated user OAuth, not application-only credentials. See the
[Fabric IQ MCP documentation](https://learn.microsoft.com/en-us/fabric/iq/connectors/fabric-iq-mcp)
for the endpoint, permissions and MCP protocol.

### Preparing delegated access

- Register a single-tenant Entra application and its enterprise application.
  Declare delegated Power BI Service permissions `Item.Read.All` and
  `Item.Execute.All` for Fabric IQ. If the integration calls the Power BI
  Reports API, also declare `Report.Read.All`. Declaring a permission does not
  grant consent; consent depends on the tenant's policy.
- The current Power BI view uses secure iframe embedding, not an access token
  from the Fabric session. For token-based embedding, implement and validate a
  separate delegated sign-in and the Power BI client. A redirect URI must serve
  the callback in the actual embedded browser flow; registering it alone is
  insufficient. Keep the existing hosting protection and verify popup and
  cookie-partition behavior before enabling the flow. Verify that the Power BI
  identity matches the Fabric viewer. If using the MSAL redirect bridge, its
  authenticated response must not include a `Cross-Origin-Opener-Policy` header,
  and its URI must exactly match the registered redirect URI. See the
  [MSAL redirect bridge guidance](https://learn.microsoft.com/en-us/entra/msal/javascript/browser/redirect-bridge).
  The current Fabric host protects every static path: unauthenticated requests
  to the app and callback return HTTP 401. MSAL's cross-origin popup relay also
  requires a same-origin top-level page. Do not switch `assetAccess` to `public`
  to work around this; that would expose the whole app. The SSO embed remains
  disabled until Fabric provides a compatible protected callback/relay flow.
- Deploy an authenticated gateway separately before setting either IQ URL.
  Bind the Fabric IQ route to the approved report or semantic model and use
  the signed-in user's delegated token. The gateway must run the MCP client and
  an agent that selects tools, composes queries and answers, and honors the
  caller's access. Do not send an Azure CLI token from the developer's account
  as a substitute for the viewer's delegated identity.
- For Work IQ, confirm the applicable billing and licensing prerequisites and
  have an administrator review the requested permission and tenant policy.
  `WorkIQAgent.Ask` requires admin consent and includes read and write access;
  exposing only approved read-only operations needs additional enforcement.

Choose **Fabric IQ** or **Work IQ** under **Answer source** to send a question
explicitly to that gateway; these choices report errors rather than falling back.
The Work IQ gateway is also configured and deployed separately. It accepts the same
question/answer contract and must authenticate the caller, use delegated user OAuth,
enforce tenant policy and allow only the approved read-only Work IQ capabilities.
Do not expose Work IQ write tools through this route. The delegated
`WorkIQAgent.Ask` permission requires admin consent and includes read and write
access to Microsoft 365 resources accessible to Work IQ within the user's scope;
verify the effective tenant and agent policies before claiming read-only operation.
Work IQ questions may access the signed-in user's Microsoft 365 data; the app
sends only the question, not fleet telemetry or chat history. No remote request is
made in local demo mode.
[Work IQ MCP documentation](https://learn.microsoft.com/en-us/microsoft-365/copilot/extensibility/work-iq/mcp/overview)
describes the endpoint and permissions. Licensing and admin consent depend on the
chosen integration; the documented Foundry integration requires a Microsoft 365
Copilot license and admin consent for `WorkIQAgent.Ask`.

Open **Ask Fabric IQ** and try the capacity-factor, maintenance, or wind-speed
questions. Analytical questions use the gateway when configured; quick operational
questions still use the dashboard snapshot. If the gateway fails, the answer
identifies the operational fallback instead of claiming a Power BI result.
The chat keeps up to eight question-and-answer pairs in memory until the app
is reloaded. Each request sends only the current question, not the previous messages;
follow-up questions must therefore include their own context. **New chat** clears
the displayed conversation and local answer cache. Press Enter to send, or
Shift+Enter for a new line.

The legacy `VITE_DATA_AGENT_URL` client is not a complete client for a published
Fabric Data Agent MCP endpoint. Do not point it directly at MCP or put credentials
in `VITE_*` settings. `WindTurbine-DataAgent` has been published and tested
against `WindTurbine Demo` in the target FT1 tenant, but the app is not yet
connected to it. Set `VITE_DATA_AGENT_WEB_URL` to the agent's Fabric portal URL
to offer a separate chat link in Ask IQ; users need access to the agent and its
source, and the in-app chat remains independent. This link is hidden in local
demo mode. A secure MCP gateway and delegated authentication are required
before enabling the integration. Microsoft documents paid F2+ or P1+ as the
usual capacity prerequisite; this tenant's result does not establish general
FT1 support.
With neither answer endpoint configured, the Rayfin/local operational demo remains available.


## Related

- [IQ Ontology Accelerator](../../README.md) — parent repo (7 ontology domains + deployment engine)
- [Solar France Rayfin App](../solar-france-rayfin/README.md) — Geo Solar Twin (SolarFarm model, France)
- [Refinery Worldwide Rayfin App](../refinery-worldwide-rayfin/README.md) — Geo Refinery Twin (OilGasRefinery model)
- [ROADMAP.md](ROADMAP.md) — shipped capabilities and forward plan


## Need help?

If you have any questions or run into any problems, please [file an issue](../../issues) on this repository.

---

<p align="center">
  <sub>Built with 💨 on <b>Microsoft Fabric</b> + <b>Rayfin</b> · React 19 · Vite · Three.js · Vitest</sub><br/>
  <sub>Part of the <a href="../../README.md">IQ Ontology Accelerator</a> — reusable industry twins for Microsoft Fabric.</sub>
</p>