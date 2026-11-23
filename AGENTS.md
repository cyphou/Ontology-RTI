<p align="center">
  <img src="assets/banner.svg" alt="IQ Ontology Accelerator" width="900"/>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Copilot%20Agents-11-5391FE?style=for-the-badge&logo=github&logoColor=white" alt="11 Agents"/>
  <img src="https://img.shields.io/badge/Multi--Agent-Architecture-742774?style=for-the-badge" alt="Multi-Agent"/>
</p>

<h1 align="center">:robot: Multi-Agent Architecture</h1>

<p align="center">
  <b>11 specialized Copilot agents for ontology design, deployment, reporting, and Fabric app engineering</b>
</p>

---

## :globe_with_meridians: Overview

This project uses a **multi-agent architecture** with 11 specialized GitHub Copilot agents and a shared instruction set. Each agent has deep expertise in a specific phase of ontology design, deployment, reporting, and Fabric app engineering across **8 industry domains**: Oil & Gas Refinery, Smart Building, Manufacturing Plant, IT Asset Management, Wind Turbine, Healthcare, Solar Farm, and Enterprise Finance + HR.

```mermaid
flowchart TB
    USER["Developer"] --> ORCH

    ORCH["Orchestrator\nEnd-to-end deployment\nerror recovery"]

    ORCH --> OD["Ontology Designer\nEntity types\nrelationships\nID allocation"]
    ORCH --> DM["Data Modeler\nCSV schema design\nFK consistency\nsample data"]
    ORCH --> GB["Graph Builder\nGQL queries\ngraph traversals\nISO 39075"]
    ORCH --> DEP["Deployer\nFabric REST API\nLakehouse / Eventhouse\nNotebook / Semantic Model"]
    ORCH --> DB["Dashboard Builder\nKQL tiles\nreal-time visuals\nauto-refresh"]
    ORCH --> AB["Agent Builder\nData Agent\nOperations Agent\nTeams integration"]
    ORCH --> RL["Report Layout\ngrid, header band\nKPI row\nstorytelling titles"]
    ORCH --> RM["Report Mockup\nspec validation\nlive DAX preview\nHTML mockup"]
    ORCH --> FAB["Fabric Apps\nRayfin apps\nlive telemetry\nscene performance"]
    ORCH --> UIW["UI Wow\nInterface QA\nvisual polish\nwow interactions"]

    RL <--> RM

    style USER fill:#333,color:#fff
    style ORCH fill:#742774,color:#fff
    style OD fill:#107C10,color:#fff
    style DM fill:#0078D4,color:#fff
    style GB fill:#107C10,color:#fff
    style DEP fill:#FF6F00,color:#fff
    style DB fill:#0078D4,color:#fff
    style AB fill:#FF6F00,color:#fff
    style RL fill:#F2C811,color:#000
    style RM fill:#F2C811,color:#000
    style FAB fill:#1f6feb,color:#fff
    style UIW fill:#C43A31,color:#fff
```

---

## :desktop_computer: Fabric Apps (browser front-ends)

Beyond the eight ontology/deployment domains, four of them also ship a **browser app** under
`apps/`, built on **Fabric Rayfin** (React 19 + Vite + Three.js + Vitest). The three industrial apps
render live telemetry on a 3D geospatial map, expose per-entity twins, and answer natural-language
questions; the Finance + HR app is a planning front-end with aggregate-only views. They are
**fallback-safe** — with no Fabric connection configured they run on a synthetic data generator and
light up real data once the connection aliases are set.

| App | Ontology model | Scope |
|-----|----------------|-------|
| [`apps/wind-turbine-rayfin`](apps/wind-turbine-rayfin/README.md) | WindTurbine | Global multi-site wind fleet |
| [`apps/solar-france-rayfin`](apps/solar-france-rayfin/README.md) | SolarFarm | France |
| [`apps/refinery-worldwide-rayfin`](apps/refinery-worldwide-rayfin/README.md) | OilGasRefinery | Worldwide |
| [`apps/enterprise-finance-hr-rayfin`](apps/enterprise-finance-hr-rayfin/README.md) | EnterpriseFinanceHR | Finance + workforce planning (aggregate-only, synthetic data) |

> The remaining domains (Smart Building, Manufacturing Plant, IT Asset, Healthcare) ship the
> ontology + deployment layer only — no browser app yet. See
> [DEVELOPMENT_PLAN.md](DEVELOPMENT_PLAN.md) for the Fabric Apps roadmap.

For **Ask Fabric IQ**, use the `fabriciq` skill to discover the approved Power BI
report or semantic model and validate answers against it. For report questions,
inspect report filters and the linked model; use model-verified answers when
available. Use `ontology-cli` for Ontology items and V2 ontology questions, not
for Power BI Q&A. A Fabric Data Agent is a separate integration.

The web apps set `VITE_FABRIC_IQ_URL` to an authenticated application gateway,
not directly to an MCP server. The gateway must bind each route to its approved
model and enforce caller permissions; for Finance + HR it must also enforce
aggregate-only access server-side. See the app READMEs for the request contract.
Fabric IQ MCP has no natural-language answer tool: an AI agent must orchestrate
its MCP tools and compose the answer. It requires delegated user OAuth; service
principal and application-only authentication are unsupported. Consult the
[Fabric IQ MCP documentation](https://learn.microsoft.com/en-us/fabric/iq/connectors/fabric-iq-mcp)
for the endpoint, permissions, protocol and current tool contract.

---

## :busts_in_silhouette: Agent Overview

| | Agent | Focus | Key Files | Activates On |
|:---:|-------|-------|-----------|:------------:|
| :dart: | **Orchestrator** | End-to-end deployment, domain selection, error recovery | `Deploy-Ontology.ps1`, `Deploy-GenericOntology.ps1` | `Deploy-*.ps1` (root) |
| :dna: | **Ontology Designer** | Entity types, relationships, ID allocation, property modelling | `Build-Ontology.ps1` per domain | `Build-Ontology.ps1` |
| :bar_chart: | **Data Modeler** | CSV schema design, FK consistency, sample data generation | `data/*.csv` per domain | `data/*.csv` |
| :spider_web: | **Graph Builder** | GQL queries, graph traversal patterns, Fabric Graph Model | `GraphQueries.gql`, `Deploy-GraphQuerySet.ps1` | `*.gql` |
| :rocket: | **Deployer** | Fabric REST API, Lakehouse, Eventhouse, Notebook, Semantic Model | `deploy/*.ps1` | `deploy/*.ps1` |
| :bar_chart: | **Dashboard Builder** | RTI Dashboard KQL tiles, real-time visualizations | `Deploy-RTIDashboard.ps1` | `*RTIDashboard*` |
| :robot: | **Agent Builder** | Data Agent, Operations Agent, Teams integration | `Deploy-DataAgent.ps1`, `Deploy-OperationsAgent.ps1` | `*Agent.ps1` |
| :art: | **Report Layout** | Page grid, header band, KPI row, storytelling titles, palette | `ontologies/*/report.spec.json` | on request |
| :chart_with_upwards_trend: | **Report Mockup** | Spec validation vs TMDL, live DAX preview, HTML mockup, deploy handoff | `report.spec.json`, `deploy/*Report*.ps1` | `report.spec.json` |
| :desktop_computer: | **Fabric Apps** | Rayfin app features, parity, telemetry UX, scene performance | `apps/*-rayfin/src/**` | `apps/*-rayfin/src/**/*.ts(x)` |
| :sparkles: | **UI Wow** | Interface testing, visual polish, accessibility, and wow-effect UX | `apps/*-rayfin/src/**`, app docs | `apps/*-rayfin/src/**/*.ts(x), apps/*-rayfin/src/**/*.css` |

---

## :jigsaw: How Agents Activate

Agents auto-activate based on the file you are editing in VS Code:

```mermaid
flowchart LR
    subgraph Files["File Being Edited"]
        F1["Build-Ontology.ps1"]
        F2["data/*.csv"]
        F3["*.gql"]
        F4["deploy/*.ps1"]
        F5["*RTIDashboard*"]
        F6["*Agent.ps1"]
        F7["report.spec.json"]
        F8["apps/*-rayfin/src/**/*.ts(x)"]
        F9["apps/*-rayfin/src/**/*.css"]
    end

    subgraph Agents["Active Agent"]
        A1["Ontology Designer"]
        A2["Data Modeler"]
        A3["Graph Builder"]
        A4["Deployer"]
        A5["Dashboard Builder"]
        A6["Agent Builder"]
        A7["Report Mockup / Report Layout"]
        A8["Fabric Apps"]
        A9["UI Wow"]
    end

    F1 --> A1
    F2 --> A2
    F3 --> A3
    F4 --> A4
    F5 --> A5
    F6 --> A6
    F7 --> A7
    F8 --> A8
    F9 --> A9

    style A1 fill:#107C10,color:#fff
    style A2 fill:#0078D4,color:#fff
    style A3 fill:#107C10,color:#fff
    style A4 fill:#FF6F00,color:#fff
    style A5 fill:#0078D4,color:#fff
    style A6 fill:#FF6F00,color:#fff
    style A7 fill:#F2C811,color:#000
    style A8 fill:#1f6feb,color:#fff
    style A9 fill:#C43A31,color:#fff
```

---

## :shield: Shared Constraints

All agents follow the hard constraints defined in `.github/agents/shared.instructions.md`:

| | Constraint | Detail |
|:---:|-----------|--------|
| :wrench: | **PowerShell 5.1 compatibility** | No `&&` operator; use `;` for chaining. Manual JSON for large payloads. |
| :key: | **Deterministic GUIDs** | MD5 hash of name strings for idempotent deployments |
| :arrows_counterclockwise: | **Fabric REST API conventions** | 202 polling, 429 retry-after with exponential backoff, LRO handling |
| :id: | **Ontology ID allocation** | Entities: 1001+, Properties: 2001+, Relationships: 3001+, Timeseries: 4001+ |
| :outbox_tray: | **OneLake DFS upload** | PUT resource=file, then PATCH append, then PATCH flush |

---

## :mag: Agent Details

<details>
<summary><h3>:dart: Orchestrator</h3></summary>

**Responsibility:** End-to-end deployment coordination across all Fabric items.

**Expertise:**
- Multi-domain deployment sequencing (Lakehouse then Notebook then Semantic Model then Ontology then etc.)
- Error recovery and retry logic
- Parameter resolution and validation
- Domain selection and configuration

**Key Commands:**
```powershell
.\Deploy-Ontology.ps1 -WorkspaceId "guid" -OntologyType SmartBuilding
.\Deploy-OilGasOntology.ps1 -WorkspaceId "guid"
```

</details>

<details>
<summary><h3>:dna: Ontology Designer</h3></summary>

**Responsibility:** Design and build ontology definitions with entity types, relationships, and properties.

**Expertise:**
- ID allocation scheme (entities 1001+, properties 2001+, relationships 3001+)
- Property type mapping (String, Int32, Int64, Double, DateTime, Boolean)
- Relationship cardinality and directionality
- Data binding configuration (Lakehouse + Eventhouse)
- 59-part ontology definition structure

**Output:** `Build-Ontology.ps1` with complete ontology definition in Base64-encoded JSON parts.

</details>

<details>
<summary><h3>:bar_chart: Data Modeler</h3></summary>

**Responsibility:** Design CSV schemas, ensure FK consistency, generate realistic sample data.

**Expertise:**
- Dimension vs Fact vs Bridge table patterns
- Foreign key integrity across all CSVs in a domain
- Realistic data generation (names, dates, values, distributions)
- Domain-specific value ranges and business rules
- SensorTelemetry schema variations per domain

**Quality Gates:**
- Every FK value must exist in the referenced dimension
- No orphan records
- Realistic value distributions (not all identical)

</details>

<details>
<summary><h3>:spider_web: Graph Builder</h3></summary>

**Responsibility:** Write GQL queries and design graph traversal patterns.

**Expertise:**
- ISO/IEC 39075:2024 compliant GQL syntax
- `MATCH` patterns with node and edge filters
- Multi-hop traversals (2-4 hops)
- Aggregation patterns (COUNT, SUM by grouping)
- Anti-pattern detection queries (missing relationships)
- 20 query patterns per domain

**Output:** `GraphQueries.gql` files with labeled queries.

</details>

<details>
<summary><h3>:rocket: Deployer</h3></summary>

**Responsibility:** Fabric REST API interactions for all item types.

**Expertise:**
- Lakehouse creation and OneLake file upload (DFS protocol)
- Notebook creation and execution (Spark job polling)
- Semantic Model creation with TMDL definition
- Eventhouse and KQL Database provisioning
- LRO (Long Running Operation) handling with 202, Location, Retry-After
- 429 rate limiting with retry-after backoff

**API Patterns:**
```
POST /v1/workspaces/{id}/items          -> 201 or 202
POST /v1/workspaces/{id}/items/{id}/updateDefinition -> 200
PUT  {onelakeUri}?resource=file          -> 201
PATCH {onelakeUri}?action=append         -> 202
PATCH {onelakeUri}?action=flush          -> 200
```

</details>

<details>
<summary><h3>:bar_chart: Dashboard Builder</h3></summary>

**Responsibility:** Create KQL Real-Time Intelligence dashboards.

**Expertise:**
- KQL Dashboard schema version 52
- Tile layout (x, y, width, height grid system)
- Visual types: line, bar, pie, scatter, table, map
- KQL query optimization for dashboard performance
- Auto-refresh configuration (30s default, 10s minimum)
- Data source binding to Eventhouse/KQL Database

**Per Domain:** 10-12 tiles with domain-specific KQL queries.

</details>

<details>
<summary><h3>:robot: Agent Builder</h3></summary>

**Responsibility:** Configure Fabric AI agents (Data Agent + Operations Agent).

**Expertise:**
- `data_agent.json` schema 2.1.0 definition
- `stage_config.json` schema 1.0.0 with AI instructions
- Lakehouse data source binding (Data Agent)
- KQL Database data source binding (Operations Agent)
- Domain-specific AI instructions with entity awareness
- Operational goal definition (5 goals per domain)
- Microsoft Teams integration for proactive alerts

</details>

<details>
<summary><h3>:art: Report Layout + :chart_with_upwards_trend: Report Mockup</h3></summary>

**Responsibility:** Design and ship the spec-driven Power BI report for a domain. These two agents hand off to each other.

**Report Layout** owns presentation in `ontologies/<Domain>/report.spec.json`:
- 1280x720 canvas on a 4px grid, 16px margins, dark header band, KPI row of identical heights
- Visual choice per business question (`kpi` with goal, `funnel`, `waterfall`, `slicer`, `textbox`, ...)
- Titles written as **findings grounded in live data** ("Every business unit is under budget"), never generic "X by Y"
- Theme palette; never changes measures or columns

**Report Mockup** owns data binding and validation:
- Validates every field in the spec against the TMDL model
- Runs one live DAX query per visual and renders `artifacts/<Domain>-report-mockup.html`
- Runs the non-blocking layout lint (`Test-ReportLayout`)
- Hands off to **Deployer** once the mockup is approved

```
ontologies/<Domain>/report.spec.json
  -> deploy/New-ReportMockup.ps1        (blocking gate: spec vs TMDL + live DAX)
       -> artifacts/<Domain>-report-mockup.html
  -> deploy/Deploy-ReportFromSpec.ps1   (PBIR from the same spec)
```

**Live specs:** [OilGasRefinery](ontologies/OilGasRefinery/report.spec.json) and
[EnterpriseFinanceHR](ontologies/EnterpriseFinanceHR/report.spec.json) (Spend vs plan, Workforce & pay, Talent pipeline).

> HR reports are aggregate-only by design: no per-employee visuals, and the data is synthetic.

</details>

---

## :heavy_plus_sign: Adding a New Domain

When adding a new industry domain, agents assist at each step:

```mermaid
flowchart TB
    subgraph Step1["1 - Design Phase"]
        DM["Data Modeler\nDesign CSV schemas"]
        OD["Ontology Designer\nDefine entities & rels"]
        GB["Graph Builder\nWrite GQL queries"]
    end

    subgraph Step2["2 - Build Phase"]
        DEP["Deployer\nCreate deploy scripts"]
        DB["Dashboard Builder\nDesign KQL tiles"]
        AB["Agent Builder\nConfigure AI agents"]
    end

    subgraph Step3["3 - Deploy Phase"]
        ORCH["Orchestrator\nEnd-to-end deployment"]
    end

    Step1 --> Step2 --> Step3

    style Step1 fill:#E8F0FE,stroke:#0078D4,color:#000
    style Step2 fill:#F3E8F9,stroke:#742774,color:#000
    style Step3 fill:#E8F8E8,stroke:#107C10,color:#000
```

### Checklist

| Step | Agent | Action |
|:----:|:-----:|--------|
| 1 | :bar_chart: Data Modeler | Create `ontologies/<Domain>/data/*.csv` with realistic sample data |
| 2 | :dna: Ontology Designer | Create `ontologies/<Domain>/Build-Ontology.ps1` |
| 3 | :spider_web: Graph Builder | Create `ontologies/<Domain>/GraphQueries.gql` |
| 4 | :rocket: Deployer | Create `Deploy-KqlTables.ps1` with 5 domain-specific tables |
| 5 | :bar_chart: Dashboard Builder | Create `Deploy-RTIDashboard.ps1` with 10+ tiles |
| 6 | :robot: Agent Builder | Create `Deploy-DataAgent.ps1` and `Deploy-OperationsAgent.ps1` |
| 7 | :art: Report Layout + :chart_with_upwards_trend: Report Mockup | Optionally add `report.spec.json`, design the pages and validate them on live data |
| 8 | :dart: Orchestrator | Register domain in `Deploy-Ontology.ps1` `$domains` hashtable |

---

<p align="center">
  <a href="README.md">:arrow_left: Back to README</a> ---
  <a href="DEVELOPMENT_PLAN.md">Development Plan :arrow_right:</a>
</p>