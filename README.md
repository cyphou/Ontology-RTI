<p align="center">
  <img src="assets/banner.svg" alt="Microsoft Fabric IQ Ontology Accelerator" width="900"/>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Microsoft%20Fabric-742774?style=for-the-badge&logo=microsoftfabric&logoColor=white" alt="Microsoft Fabric"/>
  <img src="https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black" alt="Power BI"/>
  <img src="https://img.shields.io/badge/KQL-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white" alt="KQL"/>
  <img src="https://img.shields.io/badge/PowerShell-5391FE?style=for-the-badge&logo=powershell&logoColor=white" alt="PowerShell"/>
  <img src="https://img.shields.io/badge/GQL-107C10?style=for-the-badge&logo=graphql&logoColor=white" alt="GQL"/>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/domains-8%20industries-742774?style=flat-square" alt="8 Domains"/>
  <img src="https://img.shields.io/badge/copilot%20agents-11-5391FE?style=flat-square" alt="11 Copilot Agents"/>
  <img src="https://img.shields.io/badge/Rayfin%20apps-4-0078D4?style=flat-square" alt="4 Rayfin Apps"/>
  <img src="https://img.shields.io/badge/license-MIT-green?style=flat-square" alt="License"/>
</p>

<p align="center">
  <a href="#-quick-start">Quick Start</a> ---
  <a href="#-supported-domains">Domains</a> ---
  <a href="#-what-gets-deployed">What Gets Deployed</a> ---
  <a href="#-architecture">Architecture</a> ---
  <a href="#-spec-driven-power-bi-reports">Reports</a> ---
  <a href="#-fabric-apps-browser-digital-twins">Apps</a> ---
  <a href="#-multi-agent-development">Agents</a> ---
  <a href="#-development-roadmap">Roadmap</a>
</p>

---
## :globe_with_meridians: Overview

```mermaid
flowchart LR
    subgraph Input["Package"]
        CSV["CSV Data\n152 tables"]
        ONT["Ontology\n116 entity types"]
        GQL["GQL Queries\n160+ queries"]
        SPEC["Report Spec\nreport.spec.json"]
    end

    CMD["Deploy-Ontology.ps1"] --> LH["Lakehouse\nDelta Tables"]
    CMD --> SM["Semantic Model\nDirect Lake"]
    CMD --> EH["Eventhouse\nKQL Database"]
    CMD --> ES["Eventstream\nReal-time Ingestion"]
    CMD --> OB["Ontology\nGraph Model"]
    CMD --> GQS["Graph Query Set"]
    CMD --> DASH["RTI Dashboard\n10-12 tiles"]
    CMD --> DA["Data Agent\nNL + Graph"]
    CMD --> OA["Operations Agent\nRTI + Teams"]
    CMD --> RPT["Power BI Report\nspec-driven PBIR"]

    Input --> CMD

    style CMD fill:#742774,color:#fff,stroke:#742774
    style LH fill:#0078D4,color:#fff,stroke:#0078D4
    style SM fill:#F2C811,color:#000,stroke:#F2C811
    style EH fill:#0078D4,color:#fff,stroke:#0078D4
    style ES fill:#0078D4,color:#fff,stroke:#0078D4
    style OB fill:#107C10,color:#fff,stroke:#107C10
    style GQS fill:#107C10,color:#fff,stroke:#107C10
    style DASH fill:#0078D4,color:#fff,stroke:#0078D4
    style DA fill:#FF6F00,color:#fff,stroke:#FF6F00
    style OA fill:#FF6F00,color:#fff,stroke:#FF6F00
    style RPT fill:#F2C811,color:#000,stroke:#F2C811
```

Each domain ships a **complete, ready-to-deploy package**: CSV sample data, ontology definition, graph queries, KQL enrichment tables, an eventstream for real-time ingestion, a real-time dashboard, two AI agents, and --- for domains with a `report.spec.json` --- a spec-driven Power BI report, all wired together and deployed with a single PowerShell command.

### :briefcase: Enterprise Finance + HR at a glance

The **Enterprise Finance + HR** domain is the most complete package in the repo (33 entities, 51 relationships, 35 CSVs, ~11,000 rows of explicitly synthetic data) and the reference implementation for the finance/workforce scenario:

| Capability | Where |
|------------|-------|
| Finance, compensation, attendance, absence and recruitment ontology | [Build-Ontology.ps1](ontologies/EnterpriseFinanceHR/Build-Ontology.ps1) |
| Spec-driven Power BI report (3 pages, HTML mockup gate) | [report.spec.json](ontologies/EnterpriseFinanceHR/report.spec.json) |
| Multi-page report with GenAI visuals (Decomposition Tree, Key Influencers) | [Deploy-Report.ps1](ontologies/EnterpriseFinanceHR/Deploy-Report.ps1) |
| Aggregate-only Dataflow Gen2 templates for curated `bi_*` tables | [DATAFLOW_GEN2_GUIDE.md](ontologies/EnterpriseFinanceHR/DATAFLOW_GEN2_GUIDE.md) |
| Ordered load, quality gate and model refresh orchestration | [HR_DATA_PIPELINE_GUIDE.md](ontologies/EnterpriseFinanceHR/HR_DATA_PIPELINE_GUIDE.md) |
| M365 Cowork pipeline (business Q&A, spend forecast, PowerPoint deck, Teams review) | [COWORK_SCENARIO.md](ontologies/EnterpriseFinanceHR/COWORK_SCENARIO.md) |
| Browser planning app (aggregate-only views) | [apps/enterprise-finance-hr-rayfin](apps/enterprise-finance-hr-rayfin/README.md) |

> [!IMPORTANT]
> All HR data in this repo is **synthetic** and contains no real PII. The package renders
> aggregate-only views and is **not** intended to drive automated HR decisions about individuals.

---

## :factory: Supported Domains

<table>
<tr>
<td width="14%" align="center">
<img src="assets/icons/oil-gas.svg" width="80" alt="Oil & Gas"/>

### Oil & Gas
**Refinery**
13 entities · 15 CSVs
698 rows

</td>
<td width="14%" align="center">
<img src="assets/icons/smart-building.svg" width="80" alt="Smart Building"/>

### Smart Building
**Building Ops**
12 entities · 13 CSVs
471 rows

</td>
<td width="14%" align="center">
<img src="assets/icons/manufacturing.svg" width="80" alt="Manufacturing"/>

### Manufacturing
**Plant Floor**
11 entities · 12 CSVs
370 rows

</td>
<td width="14%" align="center">
<img src="assets/icons/it-asset.svg" width="80" alt="IT Asset"/>

### IT Asset
**Infrastructure**
11 entities · 12 CSVs
355 rows

</td>
<td width="14%" align="center">
<img src="assets/icons/wind-turbine.svg" width="80" alt="Wind Turbine"/>

### Wind Turbine
**Wind Farm**
12 entities · 25 CSVs
988 rows

</td>
<td width="14%" align="center">
<img src="assets/icons/healthcare.svg" width="80" alt="Healthcare"/>

### Healthcare
**Hospital Ops**
12 entities · 14 CSVs
260 rows

</td>
<td width="14%" align="center">
<img src="assets/icons/solar.svg" width="80" alt="Solar Farm"/>

### Solar Farm
**PV Plant**
12 entities · 26 CSVs
1964 rows

</td>
</tr>
<tr>
<td><sub>Refineries, process units, equipment, pipelines, crude oil, sensors, safety alarms</sub></td>
<td><sub>Buildings, floors, zones, HVAC, lighting, elevators, occupancy, energy meters</sub></td>
<td><sub>Plants, production lines, machines, quality checks, materials, batches, OEE</sub></td>
<td><sub>Datacenters, racks, servers, VMs, applications, incidents, licenses</sub></td>
<td><sub>Wind farms, turbines, nacelles, blades, towers, power output, weather stations</sub></td>
<td><sub>Hospitals, departments, wards, physicians, nurses, patients, devices, medications</sub></td>
<td><sub>Solar plants, PV arrays, inverters, strings, trackers, energy production, weather</sub></td>
</tr>
</table>

### :briefcase: Enterprise Finance + HR

**33 entities · 51 relationships · 35 CSVs · ~11,000 rows** --- finance and workforce planning across
legal entities, cost centers, budgets, actuals and forecasts, plus compensation, time & attendance,
absence and recruitment. Data is explicitly **synthetic** and contains no real PII; the
[planning app](apps/enterprise-finance-hr-rayfin/README.md) and the report render **aggregate-only**
views. This package is not for automated HR decisions about individuals. It ships the full deployment
chain plus a [spec-driven Power BI report](#-spec-driven-power-bi-reports), Dataflow Gen2 templates,
a DataPipeline, and the M365 Cowork scenario. RTI and Eventhouse capabilities are optional extensions.

---

## :zap: Quick Start

### :dart: One-Command Deployment

```powershell
# Interactive domain menu
.\Deploy-Ontology.ps1 -WorkspaceId "your-workspace-guid"
```

```
  +==============================================================+
  |    Microsoft Fabric IQ Ontology Accelerator                   |
  |    Multi-Domain Deployment                                    |
  +==============================================================+
  |                                                               |
  |    [1]  Oil & Gas Refinery                                    |
  |    [2]  Smart Building                                        |
  |    [3]  Manufacturing Plant                                   |
  |    [4]  IT Asset Management                                   |
  |    [5]  Wind Turbine / Wind Farm                              |
  |    [6]  Healthcare                                            |
  |    [7]  Solar Farm                                            |
    |    [8]  Enterprise Finance + HR                               |
  |                                                               |
  +==============================================================+
```

### :wrench: Direct Domain Selection

```powershell
# Deploy a specific domain
.\Deploy-Ontology.ps1 -WorkspaceId "guid" -OntologyType SmartBuilding
.\Deploy-Ontology.ps1 -WorkspaceId "guid" -OntologyType Healthcare
.\Deploy-Ontology.ps1 -WorkspaceId "guid" -OntologyType EnterpriseFinanceHR

# Skip optional components
.\Deploy-Ontology.ps1 -WorkspaceId "guid" -OntologyType ITAsset -SkipDataAgent -SkipDashboard

# Original Oil & Gas (backward compatible)
.\Deploy-OilGasOntology.ps1 -WorkspaceId "your-workspace-guid"
```

> [!TIP]
> **Prerequisites:** PowerShell 5.1+, Az module, Fabric workspace (F2+ capacity). See [SETUP_GUIDE.md](SETUP_GUIDE.md) for detailed instructions.

---

## :gear: What Gets Deployed

Each domain deploys up to **10 Fabric items** in a coordinated pipeline:

```mermaid
flowchart TB
    subgraph Step1["1 - Data Layer"]
        direction LR
        LH["Lakehouse\nDelta tables from CSVs"]
        NB["Notebook\nPySpark to Delta"]
        EH["Eventhouse\nKQL database + tables"]
    end

    subgraph Step2["2 - Model Layer"]
        direction LR
        SM["Semantic Model\nDirect Lake + rels"]
        ONT["Ontology\nEntity types + rels"]
        GM["Graph Model\nTopology from ontology"]
    end

    subgraph Step3["3 - Experience Layer"]
        direction LR
        GQS["Graph Query Set\nGQL traversal queries"]
        DASH["RTI Dashboard\n10-12 KQL tiles"]
        RPT["Power BI Report\nspec-driven PBIR"]
        DA["Data Agent\nNL queries on Lakehouse"]
        OA["Operations Agent\nRTI monitoring + Teams"]
    end

    Step1 --> Step2 --> Step3

    style Step1 fill:#E8F0FE,stroke:#0078D4,color:#000
    style Step2 fill:#F3E8F9,stroke:#742774,color:#000
    style Step3 fill:#E8F8E8,stroke:#107C10,color:#000
```

| # | Item | Per Domain | Description |
|---|------|:----------:|-------------|
| :file_cabinet: | **Lakehouse** | 11-14 tables | CSV to Delta via PySpark notebook |
| :triangular_ruler: | **Semantic Model** | 13-17 rels | Direct Lake mode, star/snowflake schema |
| :satellite: | **Eventhouse** | 5 KQL tables | Enriched telemetry + operational metrics |
| :zap: | **Eventstream** | 1 stream | Custom App source to KQL Database destination |
| :dna: | **Ontology** | 11-13 types | Entity types, properties, relationships |
| :spider_web: | **Graph Model** | auto | Topology derived from ontology |
| :mag: | **Graph Query Set** | 20 queries | GQL traversal patterns (pushed via API) |
| :bar_chart: | **RTI Dashboard** | 10-12 tiles | Real-time KQL visualizations (schema v52) |
| :chart_with_upwards_trend: | **Power BI Report** | 2-3 pages | Built from `report.spec.json` (8 of 8 domains) |
| :robot: | **AI Agents** | 2 agents | Data Agent + Operations Agent |
---

## :building_construction: Architecture

### Enterprise Finance + HR application boundaries

The HR Rayfin app separates **semantic-model DAX reads**, **operational SQL write-back** and
**browser-only personalization**. Scenarios, model-input proposals and KPI review comments are
stored through the Rayfin data API, not written into the Direct Lake facts or existing report.
Demo profiles customize navigation and visuals; they are not authorization roles. See the
[Finance + HR architecture](apps/enterprise-finance-hr-rayfin/ARCHITECTURE.md) for diagrams,
component responsibilities, declared permissions and integrations still requiring verification.

### :open_file_folder: Project Structure

```
OntologyAccelerator/
|-- README.md                                <-- You are here
|-- SETUP_GUIDE.md                           <-- Step-by-step Fabric setup
|-- SEMANTIC_MODEL_GUIDE.md                  <-- Power BI model configuration
|-- AGENTS.md                                <-- Multi-agent architecture
|-- DEVELOPMENT_PLAN.md                      <-- Sprint roadmap
|
|-- Deploy-Ontology.ps1                      <-- Multi-domain entry point
|-- Deploy-OilGasOntology.ps1                <-- Original single-domain script
|
|-- deploy/                                  <-- Shared deployment engine
|   |-- Deploy-GenericOntology.ps1           <-- Generic deployment orchestrator
|   |-- Build-Ontology.ps1                   <-- Ontology definition builder
|   |-- Build-GraphModel-v2.ps1              <-- Graph model builder
|   |-- Deploy-GraphQuerySet.ps1             <-- GQL query set deployer (pushes queries via API)
|   |-- Deploy-Eventstream.ps1               <-- Eventstream deployer (real-time ingestion)
|   |-- Deploy-KqlTables.ps1                 <-- KQL table creation (fallback)
|   |-- Deploy-RTIDashboard.ps1              <-- Dashboard deployer (fallback)
|   |-- Deploy-DataAgent.ps1                 <-- Data Agent deployer (fallback)
|   |-- Deploy-OperationsAgent.ps1           <-- Operations Agent deployer (fallback)
|   |-- ReportSpec.ps1                       <-- Shared report spec parsing, validation + layout lint
|   |-- New-ReportMockup.ps1                 <-- Report validation gate + HTML mockup on live data
|   |-- report-mockup.template.html          <-- Mockup renderer (SVG visuals, PBIR mapping badges)
|   |-- Deploy-ReportFromSpec.ps1            <-- PBIR report builder (same spec as the mockup)
|   |-- Deploy-BulkImport.ps1               <-- Bulk entity import
|   |-- Send-TelemetrySimulator.ps1          <-- Real-time event simulator
|   |-- New-OntologyDomain.ps1               <-- Domain scaffolding wizard
|   |-- Validate-Deployment.ps1              <-- Post-deploy validation
|   |-- LoadDataToTables.py                  <-- PySpark notebook template
|   +-- SemanticModel/                       <-- TMDL semantic model (Direct Lake)
|
|-- ontologies/
|   |-- OilGasRefinery/                      <-- Oil & Gas domain (+ report.spec.json)
|   |-- SmartBuilding/                       <-- Smart Building domain
|   |-- ManufacturingPlant/                  <-- Manufacturing domain
|   |-- ITAsset/                             <-- IT Asset domain
|   |-- WindTurbine/                         <-- Wind Turbine domain
|   |-- Healthcare/                          <-- Healthcare domain
|   |-- SolarFarm/                           <-- Solar Farm domain
|   +-- EnterpriseFinanceHR/                 <-- Finance + HR domain (report spec, dataflows,
|       |                                        DataPipeline, quality gate, Cowork scenario)
|       +-- (same structure per domain)
|
|-- apps/                                    <-- Browser digital-twin front-ends (Fabric Rayfin)
|   |-- wind-turbine-rayfin/                 <-- Geo Wind Twin (WindTurbine model, backend-persisted twin graph)
|   |-- solar-france-rayfin/                 <-- Geo Solar Twin, France (SolarFarm model)
|   |-- refinery-worldwide-rayfin/           <-- Geo Refinery Twin (OilGasRefinery model)
|   +-- enterprise-finance-hr-rayfin/        <-- Finance + HR planning app (aggregate-only views)
|
|-- artifacts/                               <-- Generated output (report mockups, insights, screenshots)
|
|-- .github/
|   |-- workflows/ci.yml                     <-- GitHub Actions CI pipeline
|   +-- agents/                              <-- 11 Copilot agent definitions
|       +-- shared.instructions.md
|
|-- diagrams/
|   +-- ontology_diagram.md
```

### :arrows_counterclockwise: Domain Script Resolution

The generic deployer uses a **domain-first fallback** pattern:

```mermaid
flowchart LR
    A["Deploy-GenericOntology.ps1"] --> B{"Script in\nontologies/Domain/?"}
    B -- Yes --> C["Use domain-specific"]
    B -- No --> D["Fallback to deploy/"]

    style A fill:#742774,color:#fff
    style C fill:#107C10,color:#fff
    style D fill:#0078D4,color:#fff
```
---

## :factory: Domain Details

<details>
<summary><h3>:oil_drum: Oil & Gas Refinery</h3></summary>

**13 entity types** | **17 relationships** | **14 CSVs** | **445 rows**

```mermaid
graph TB
    subgraph Assets["Physical Assets"]
        REF["Refinery"]
        PU["ProcessUnit"]
        EQ["Equipment"]
        PL["Pipeline"]
        TK["StorageTank"]
    end

    subgraph Materials["Materials"]
        CO["CrudeOil"]
        RP["RefinedProduct"]
    end

    subgraph Monitoring["Monitoring"]
        SN["Sensor"]
        AL["SafetyAlarm"]
    end

    subgraph Operations["Operations"]
        ME["MaintenanceEvent"]
        EM["Employee"]
        PR["ProductionRecord"]
    end

    REF -->|contains| PU
    PU -->|hasEquipment| EQ
    CO -->|feeds| PU
    PU -->|produces| RP
    PL -->|connects| PU
    TK -->|stores| RP
    TK -->|locatedAt| REF
    SN -->|monitors| EQ
    AL -->|raisedBy| SN
    ME -->|targets| EQ
    ME -->|performedBy| EM
    EM -->|assignedTo| REF

    style REF fill:#742774,color:#fff
    style PU fill:#742774,color:#fff
    style EQ fill:#742774,color:#fff
```

**KQL Tables:** SensorReading | EquipmentAlert | ProcessMetric | PipelineFlow | TankLevel

**Dashboard:** 12 tiles (sensor lines, alert pies, refinery map, throughput, tank levels)

</details>

<details>
<summary><h3>:office: Smart Building</h3></summary>

**12 entity types** | **11 relationships** | **13 CSVs** | **498 rows**

```mermaid
graph TB
    subgraph Infra["Infrastructure"]
        BLD["Building"]
        FLR["Floor"]
        ZN["Zone"]
    end

    subgraph Systems["Systems"]
        HVAC["HVAC"]
        LGT["Lighting"]
        ELV["Elevator"]
        EM["EnergyMeter"]
    end

    subgraph Monitor["Monitoring"]
        SN["Sensor"]
        AP["AccessPoint"]
        AL["Alert"]
    end

    BLD -->|has| FLR
    FLR -->|contains| ZN
    ZN -->|equippedWith| HVAC
    ZN -->|equippedWith| LGT
    ZN -->|has| SN
    BLD -->|has| ELV
    SN -->|triggers| AL

    style BLD fill:#0078D4,color:#fff
    style FLR fill:#0078D4,color:#fff
    style ZN fill:#0078D4,color:#fff
```

**KQL Tables:** SensorReading | BuildingAlert | HVACMetric | EnergyConsumption | OccupancyMetric

**Dashboard:** 10 tiles (HVAC efficiency, energy cost, zone occupancy, anomalies)

</details>

<details>
<summary><h3>:factory: Manufacturing Plant</h3></summary>

**11 entity types** | **11 relationships** | **12 CSVs** | **444 rows**

```mermaid
graph TB
    subgraph Plant["Plant Floor"]
        PLT["Plant"]
        LN["ProductionLine"]
        MC["Machine"]
    end

    subgraph Prod["Production"]
        PRD["Product"]
        MAT["Material"]
        BATCH["ProductionBatch"]
    end

    subgraph Quality["Quality"]
        QC["QualityCheck"]
        SN["Sensor"]
        AL["Alert"]
    end

    PLT -->|has| LN
    LN -->|contains| MC
    MC -->|monitored_by| SN
    BATCH -->|produces| PRD
    BATCH -->|uses| MAT
    QC -->|checks| BATCH
    SN -->|triggers| AL

    style PLT fill:#107C10,color:#fff
    style LN fill:#107C10,color:#fff
    style MC fill:#107C10,color:#fff
```

**KQL Tables:** SensorReading | PlantAlert | ProductionMetric | MachineHealth | QualityMetric

**Dashboard:** 10 tiles (OEE bar, machine health, production throughput, defect rate, quality)

</details>

<details>
<summary><h3>:desktop_computer: IT Asset Management</h3></summary>

**11 entity types** | **10 relationships** | **12 CSVs** | **381 rows**

```mermaid
graph TB
    subgraph Infra["Infrastructure"]
        DC["DataCenter"]
        RK["Rack"]
        SRV["Server"]
        VM["VirtualMachine"]
    end

    subgraph Software["Software"]
        APP["Application"]
        DB["Database"]
        LIC["License"]
    end

    subgraph Ops["Operations"]
        NET["NetworkDevice"]
        USR["User"]
        INC["Incident"]
    end

    DC -->|contains| RK
    RK -->|hosts| SRV
    SRV -->|runs| VM
    VM -->|hosts| APP
    APP -->|uses| DB
    INC -->|affects| SRV
    INC -->|reported_by| USR

    style DC fill:#FF6F00,color:#fff
    style RK fill:#FF6F00,color:#fff
    style SRV fill:#FF6F00,color:#fff
```

**KQL Tables:** ServerMetric | InfraAlert | ApplicationHealth | NetworkMetric | IncidentMetric

**Dashboard:** 10 tiles (CPU/memory lines, app health, network bandwidth, incident resolution)

</details>

<details>
<summary><h3>:wind_face: Wind Turbine / Wind Farm</h3></summary>

**12 entity types** | **12 relationships** | **13 CSVs** | **651 rows**

```mermaid
graph TB
    subgraph Fleet["Wind Fleet"]
        WF["WindFarm"]
        WT["Turbine"]
        NC["Nacelle"]
        BL["Blade"]
        TW["Tower"]
    end

    subgraph Elec["Electrical"]
        TR["Transformer"]
        PO["PowerOutput"]
    end

    subgraph Monitor["Monitoring"]
        SN["Sensor"]
        WS["WeatherStation"]
        AL["Alert"]
    end

    subgraph Ops["Operations"]
        TN["Technician"]
        ME["MaintenanceEvent"]
    end

    WF -->|contains| WT
    WT -->|has| NC
    WT -->|has| BL
    WT -->|has| TW
    WT -->|monitored_by| SN
    WF -->|has| WS
    WF -->|has| TR
    PO -->|generated_by| WT
    AL -->|affects| WT
    ME -->|performed_on| WT
    ME -->|performed_by| TN

    style WF fill:#00897B,color:#fff
    style WT fill:#00897B,color:#fff
    style NC fill:#00897B,color:#fff
```

**KQL Tables:** TurbineReading | TurbineAlert | PowerOutputMetric | WeatherMetric | MaintenanceMetric

**Dashboard:** 10 tiles (power output, capacity factor, wind vs power scatter, icing risk, weather)

The Wind legacy ontology builder supports `-DefinitionOnly` to inspect its complete
definition without updating an ontology. It resolves the parent Eventhouse from
the KQL database and rejects mismatched source metadata; `-FabricApiBase` can
select a non-default Fabric API host. Before deployment, verify that Lakehouse
sources are managed tables without column mapping or OneLake security.

</details>

<details>
<summary><h3>:hospital: Healthcare</h3></summary>

**9 entity types** | **7 relationships** | **14 CSVs** | **260 rows**

```mermaid
graph TB
    subgraph Facility["Facility"]
        HOS["Hospital"]
        DEP["Department"]
        WRD["Ward"]
    end

    subgraph Staff["Staff"]
        PHY["Physician"]
        NRS["Nurse"]
    end

    subgraph Patients["Patient Care"]
        PAT["Patient"]
        MED["Medication"]
        DEV["MedicalDevice"]
        SN["Sensor"]
    end

    HOS -->|has| DEP
    DEP -->|contains| WRD
    WRD -->|admits| PAT
    WRD -->|staffedBy| NRS
    WRD -->|equippedWith| DEV
    DEV -->|monitored_by| SN
    PHY -->|assignedTo| DEP

    style HOS fill:#D32F2F,color:#fff
    style DEP fill:#D32F2F,color:#fff
    style WRD fill:#D32F2F,color:#fff
```

**KQL Tables:** PatientVitals | ClinicalAlert | LabMetric | MedicationEvent | DeviceReading

**Dashboard:** 10 tiles (patient vitals, clinical alerts, lab results, medication timeline, device status)

</details>

<details>
<summary><h3>:briefcase: Enterprise Finance + HR</h3></summary>

**33 entity types** | **51 relationships** | **35 CSVs** | **~11,000 rows** (all synthetic)

```mermaid
graph TB
    subgraph Org["Organization"]
        LE["LegalEntity"]
        BU["BusinessUnit"]
        CC["CostCenter"]
        DEP["Department"]
    end

    subgraph People["People & Pay"]
        EMP["Employee"]
        POS["Position"]
        JF["JobFamily"]
        ECS["EmployeeCompensationSnapshot"]
    end

    subgraph Finance["Finance"]
        FP["FiscalPeriod"]
        BP["BudgetPlan"]
        AL["ActualLedger"]
        FS["ForecastScenario"]
    end

    subgraph Talent["Time & Talent"]
        TAD["TimeAttendanceDaily"]
        ABS["AbsenceEpisode"]
        REQ["JobRequisition"]
        OFF["Offer"]
    end

    LE -->|owns| BU
    BU -->|funds| CC
    BU -->|contains| DEP
    DEP -->|employs| EMP
    EMP -->|holds| POS
    POS -->|belongsTo| JF
    ECS -->|compensates| EMP
    BP -->|plannedFor| CC
    AL -->|postedTo| CC
    FS -->|forecasts| CC
    AL -->|inPeriod| FP
    TAD -->|recordedFor| EMP
    ABS -->|takenBy| EMP
    REQ -->|opensFor| POS
    OFF -->|fills| REQ

    style LE fill:#0B2545,color:#fff
    style BU fill:#0B2545,color:#fff
    style CC fill:#0B2545,color:#fff
```

**KQL Tables:** FinanceVariance | PayrollCostAnomaly | WorkforceMovement | ForecastFreshness | PlanningException

**Dashboard:** 5 tiles (budget variance, payroll cost anomaly, workforce movement, forecast freshness, planning exceptions)

**Power BI report:** 3 pages built from [report.spec.json](ontologies/EnterpriseFinanceHR/report.spec.json) --- Spend vs plan, Workforce & pay, Talent pipeline

**Extras:** Dataflow Gen2 templates for curated `bi_*` tables, a DataPipeline with a Python quality gate, and the M365 Cowork scenario (business Q&A, spend forecast, PowerPoint deck, Teams review)

> Aggregate-only by design. No individual-level HR decisioning, and the data is synthetic.

</details>
---

## :bar_chart: KQL Real-Time Dashboards

<p align="center">
  <img src="https://img.shields.io/badge/total%20tiles-77-0078D4?style=for-the-badge" alt="77 tiles"/>
  <img src="https://img.shields.io/badge/KQL%20tables-40-742774?style=for-the-badge" alt="40 KQL tables"/>
  <img src="https://img.shields.io/badge/auto--refresh-30s-107C10?style=for-the-badge" alt="30s refresh"/>
</p>

Each domain deploys its own RTI dashboard with domain-specific KQL queries:

| Domain | Dashboard | Tiles | Key Visuals |
|--------|-----------|:-----:|-------------|
| :oil_drum: Oil & Gas | `RefineryTelemetryDashboard` | 12 | Sensor lines, refinery map, tank levels, alert pies |
| :office: Smart Building | `SmartBuildingDashboard` | 10 | HVAC efficiency, energy cost, zone occupancy |
| :factory: Manufacturing | `ManufacturingDashboard` | 10 | OEE bars, machine health, defect trends |
| :desktop_computer: IT Asset | `ITAssetDashboard` | 10 | CPU/memory lines, app health, incident resolution |
| :wind_face: Wind Turbine | `WindTurbineDashboard` | 10 | Power output, wind-power scatter, icing risk |
| :hospital: Healthcare | `HealthcareDashboard` | 10 | Patient vitals, clinical alerts, lab results, device status |
| :sunny: Solar Farm | `SolarFarmDashboard` | 10 | Array power output, inverter efficiency, irradiance vs yield |
| :briefcase: Enterprise Finance + HR | `EnterpriseFinanceHRDashboard` | 5 | Budget variance, payroll cost anomaly, workforce movement, forecast freshness, planning exceptions |

---

## :spider_web: Graph Query Set (GQL)

<p align="center">
  <img src="https://img.shields.io/badge/ISO%2FIEC%2039075-2024-107C10?style=for-the-badge" alt="ISO GQL"/>
  <img src="https://img.shields.io/badge/queries%20per%20domain-20-742774?style=for-the-badge" alt="20 per domain"/>
</p>

Each domain includes **20 GQL queries** covering:

| Pattern | Example |
|---------|---------|
| :globe_with_meridians: Full topology | `MATCH (n)-[e]->(m) RETURN n, e, m` |
| :mag: Entity drill-down | `MATCH (r:Refinery)-[:contains]->(pu) RETURN r, pu` |
| :link: Multi-hop traversal | Crude to ProcessUnit to Product (3+ hops) |
| :bar_chart: Aggregations | Alert counts by severity, maintenance costs |
| :warning: Anti-patterns | Equipment without recent maintenance |

> [!NOTE]
> GQL queries are automatically pushed to the Graph Query Set via the definition API. Open the GQS in Fabric to run queries visually.

---

## :robot: AI Agents

<p align="center">
  <img src="https://img.shields.io/badge/Data%20Agents-8-FF6F00?style=for-the-badge" alt="8 Data Agents"/>
  <img src="https://img.shields.io/badge/Operations%20Agents-8-742774?style=for-the-badge" alt="8 Ops Agents"/>
  <img src="https://img.shields.io/badge/Microsoft%20Teams-6264A7?style=for-the-badge&logo=microsoftteams&logoColor=white" alt="Teams"/>
</p>

```mermaid
flowchart LR
    subgraph DataAgent["Data Agent"]
        LH["Lakehouse"] --> DA["NL queries\nover graph model"]
    end

    subgraph OpsAgent["Operations Agent"]
        KQL["KQL Database"] --> OA["Real-time monitoring\n5 operational goals"]
        OA --> TEAMS["Microsoft Teams\nProactive alerts"]
    end

    style DA fill:#FF6F00,color:#fff
    style OA fill:#742774,color:#fff
    style TEAMS fill:#6264A7,color:#fff
```

| Domain | Data Agent | Ops Agent | Operational Goals |
|--------|:----------:|:---------:|-------------------|
| :oil_drum: Oil & Gas | :white_check_mark: | :white_check_mark: | Equipment health - Safety - Production - Maintenance - Supply chain |
| :office: Smart Building | :white_check_mark: | :white_check_mark: | HVAC comfort - Energy optimization - Safety - Alerts - Maintenance |
| :factory: Manufacturing | :white_check_mark: | :white_check_mark: | Production efficiency - Machine health - Quality - Safety - Maintenance |
| :desktop_computer: IT Asset | :white_check_mark: | :white_check_mark: | Server health - App performance - Network - Incidents - Capacity |
| :wind_face: Wind Turbine | :white_check_mark: | :white_check_mark: | Turbine performance - Predictive maintenance - Weather - Grid - Fleet |
| :hospital: Healthcare | :white_check_mark: | :white_check_mark: | Patient vitals - Clinical alerts - Lab monitoring - Medication safety - Device management |
| :sunny: Solar Farm | :white_check_mark: | :white_check_mark: | Array performance - Inverter health - Irradiance forecasting - Soiling - Grid export |
| :briefcase: Enterprise Finance + HR | :white_check_mark: | :white_check_mark: | Budget variance - Payroll cost - Workforce movement - Forecast freshness - Planning exceptions |

> [!IMPORTANT]
> The Enterprise Finance + HR agents answer **aggregate** planning questions (spend vs budget,
> headcount trend, funnel conversion). They are not designed to profile, rank or evaluate
> individual employees, and the underlying data is synthetic.

---

## :chart_with_upwards_trend: Spec-Driven Power BI Reports

<p align="center">
  <img src="https://img.shields.io/badge/mockup-first-F2C811?style=for-the-badge" alt="Mockup first"/>
  <img src="https://img.shields.io/badge/PBIR-v2-742774?style=for-the-badge" alt="PBIR v2"/>
  <img src="https://img.shields.io/badge/validated%20on-live%20DAX-107C10?style=for-the-badge" alt="Live DAX"/>
</p>

Reports are **not** hand-written PBIR. A single `report.spec.json` per domain drives both an HTML
mockup and the deployed report, so what you approve is exactly what ships.

```mermaid
flowchart LR
    SPEC["ontologies/Domain/\nreport.spec.json"] --> GATE["New-ReportMockup.ps1\nvalidation gate"]
    GATE --> HTML["artifacts/Domain-\nreport-mockup.html"]
    GATE --> BUILD["Deploy-ReportFromSpec.ps1\nPBIR builder"]
    BUILD --> PBI["Power BI report\nin the workspace"]
    BUILD --> PBIP["PBIP project\n(-PbipOutDir)"]

    style SPEC fill:#742774,color:#fff
    style GATE fill:#107C10,color:#fff
    style HTML fill:#F2C811,color:#000
    style BUILD fill:#0078D4,color:#fff
    style PBI fill:#F2C811,color:#000
    style PBIP fill:#8DA9C4,color:#000
```

The gate is **blocking**: it checks every field in the spec against the TMDL semantic model, runs one
live DAX query per visual, and refuses to deploy if anything is unknown, empty or overlapping
(override with `-Force`). A second, **non-blocking** layout lint flags off-grid boxes, tight margins,
mismatched KPI heights, overcrowded pages and generic `"X by Y"` titles.

| Capability | Detail |
|------------|--------|
| Visual types | `card` `kpi` `bar` `column` `line` `donut` `combo` `funnel` `waterfall` `map` `table` `gauge` `slicer` `textbox` `logo` |
| Visual selection | [`deploy/visual-mapping.json`](deploy/visual-mapping.json) maps business need to visual, with the anti-patterns that rule one out |
| Branding | [`deploy/domain-branding.json`](deploy/domain-branding.json) gives each domain a palette derived from its own icon; the theme, logo and mockup all read it |
| Live validation | One DAX query per visual against the deployed semantic model |
| Design lint | Static layout checks plus data-aware checks (a donut with 9 slices, a waterfall with nothing negative) |
| Accessibility | `altText` on every visual, axis titles off, logos out of the tab order |
| Safe replace | Deploys under a temp name, then removes the previous same-name report |
| Verification | Server-side `ExportTo` PNG render (the web canvas is a cross-origin iframe) |

### Choosing the visual

The mapping is grounded in Microsoft's report and dashboard design guidance, and the lint enforces it:

| Need | Visual | Ruled out because |
|------|--------|-------------------|
| One number, no target | `card` | a `gauge` without a goal is decoration |
| Progress toward a target | `kpi` + `goalMeasures` | a `kpi` with no goal renders as a plain number |
| Compare named categories | sorted `bar` | bar and column beat circular charts for comparison |
| Part-to-whole, few slices | `donut` | 7+ slices, or when the point is to rank |
| Trend over many periods | `line` | a `column` chart past 12 periods |
| Two measures, different scales | `combo` | one axis hides the smaller measure |
| Contribution to a change | `waterfall` | when no value is negative, nothing subtracts |
| Ordered stage drop-off | `funnel` | categories that are not sequential |
| Exact values | `table` | fewer than 4 rows is a card |

### Brand and logo

Each domain carries a palette taken from its own icon, plus a generated logo lockup:

```powershell
.\deploy\New-DomainLogos.ps1                 # all domains
.\deploy\New-DomainLogos.ps1 -Domain SolarFarm
```

A spec that names its `domain` inherits that palette and logo, so colour is not restated per report.
Semantic `good` / `neutral` / `bad` are reserved for meaning and never reused as series colours.

```powershell
# Preview only: validate the spec and build the HTML mockup on live data
.\deploy\Deploy-ReportFromSpec.ps1 -SpecPath .\ontologies\EnterpriseFinanceHR\report.spec.json `
    -WorkspaceId "guid" -SemanticModelId "guid" -MockupOnly

# Deploy once the mockup is approved
.\deploy\Deploy-ReportFromSpec.ps1 -SpecPath .\ontologies\EnterpriseFinanceHR\report.spec.json `
    -WorkspaceId "guid" -SemanticModelId "guid"
```

| Domain | Spec | Pages |
|--------|------|-------|
| :oil_drum: Oil & Gas Refinery | [report.spec.json](ontologies/OilGasRefinery/report.spec.json) | Executive overview - Safety & maintenance - Storage & assets |
| :briefcase: Enterprise Finance + HR | [report.spec.json](ontologies/EnterpriseFinanceHR/report.spec.json) | Spend vs plan - Workforce & pay - Talent pipeline |
| :hospital: Healthcare | [report.spec.json](ontologies/Healthcare/report.spec.json) | Capacity & staffing - Clinical activity |
| :desktop_computer: IT Asset | [report.spec.json](ontologies/ITAsset/report.spec.json) | Infrastructure - Incidents & licences |
| :factory: Manufacturing Plant | [report.spec.json](ontologies/ManufacturingPlant/report.spec.json) | Production & quality - Machines & maintenance |
| :office: Smart Building | [report.spec.json](ontologies/SmartBuilding/report.spec.json) | Portfolio - Systems & alerts |
| :sunny: Solar Farm | [report.spec.json](ontologies/SolarFarm/report.spec.json) | Fleet & production - Equipment & reliability |
| :wind_face: Wind Turbine | [report.spec.json](ontologies/WindTurbine/report.spec.json) | Fleet output - Reliability |

> [!NOTE]
> Solar Farm now has a generated Direct Lake model for all 26 CSVs, with 30 measures and 15 relationships,
> plus a report spec. Its RTI path is Custom App Eventstream → `SolarTelemetryRaw` → Update Policies →
> `ArrayReading` + ontology time-series `ArrayTelemetry`. Its production CSV covers **one day only**;
> sustained trends come from the RTI stream, not the static sample. The report spec is statically
> validated but still needs its first live mockup against the deployed workspace.
>
> Healthcare, IT Asset, Manufacturing Plant, Smart Building, Solar Farm and Wind Turbine specs are
> statically validated against TMDL and relationship paths. Only Oil & Gas and Enterprise Finance + HR
> have been validated on live data; rewrite the other titles as findings after their first live mockup.

> [!NOTE]
> `Deploy-Ontology.ps1` runs this chain automatically (Step 11) for any domain that has a
> `report.spec.json`. Use `-SkipReport` to opt out. Two Copilot agents work on the spec:
> **@report-layout** designs the pages, **@report-mockup** validates and previews them.

---

## :robot: Multi-Agent Development

This project uses **11 specialized Copilot agents** for AI-assisted development:

```mermaid
flowchart TB
    ORCH["Orchestrator\nEnd-to-end deployment"]

    ORCH --> OD["Ontology Designer\nEntity types, IDs, relationships"]
    ORCH --> DM["Data Modeler\nCSV schemas, FK integrity"]
    ORCH --> GB["Graph Builder\nGQL queries, traversals"]
    ORCH --> DEP["Deployer\nFabric REST API, Lakehouse"]
    ORCH --> DB["Dashboard Builder\nKQL tiles, RTI visuals"]
    ORCH --> AB["Agent Builder\nData + Operations agents"]
    ORCH --> RL["Report Layout\nGrid, KPI row, storytelling titles"]
    ORCH --> RM["Report Mockup\nSpec validation, HTML preview"]
    ORCH --> FAB["Fabric Apps\nRayfin app features, telemetry UX"]
    ORCH --> UIW["UI Wow\nVisual polish, accessibility"]

    RL <--> RM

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

Agents auto-activate based on the file you are editing. See [AGENTS.md](AGENTS.md) for full details.

---

## :shield: Shared Constraints

| Constraint | Detail |
|:----------:|--------|
| :wrench: | **PowerShell 5.1+** --- no `&&`, use `;` for chaining |
| :key: | **Deterministic GUIDs** --- MD5 hash for idempotent deployments |
| :arrows_counterclockwise: | **Fabric REST API** --- 202 polling, 429 retry-after, LRO handling |
| :id: | **ID allocation** --- Entities 1001+, Properties 2001+, Relationships 3001+, Timeseries 4001+ |
| :outbox_tray: | **OneLake DFS** --- PUT resource=file then PATCH append then PATCH flush |

---

## :clipboard: Adding a New Domain

> [!TIP]
> Use the scaffolding wizard to generate the full domain skeleton:
> ```powershell
> .\deploy\New-OntologyDomain.ps1 -DomainName "SmartAgriculture" -DisplayName "Smart Agriculture" -Entities "Farm,Field,Crop,Sensor"
> ```

```mermaid
flowchart LR
    A["1 Create folder\nontologies/Domain/"] --> B["2 Add CSVs\ndata/*.csv"]
    B --> C["3 Build ontology\nBuild-Ontology.ps1"]
    C --> D["4 Write GQL\nGraphQueries.gql"]
    D --> E["5 Add KQL/Dashboard\nDeploy-*.ps1"]
    E --> F["6 Register domain\nDeploy-Ontology.ps1"]

    style A fill:#742774,color:#fff
    style F fill:#107C10,color:#fff
```

1. Create `ontologies/<DomainName>/` with `data/`, `Build-Ontology.ps1`, `GraphQueries.gql`
2. Add domain-specific: `Deploy-KqlTables.ps1`, `Deploy-RTIDashboard.ps1`, `Deploy-DataAgent.ps1`, `Deploy-OperationsAgent.ps1`
3. Optionally add `report.spec.json` to get a validated Power BI report (see [Spec-Driven Power BI Reports](#-spec-driven-power-bi-reports))
4. Add domain entry to `$domains` hashtable in `Deploy-Ontology.ps1`
5. Run `.\Deploy-Ontology.ps1 -WorkspaceId "guid" -OntologyType <DomainName>`

---

## :globe_with_meridians: Fabric Apps (browser digital twins)

Beyond the PowerShell/Python deployment engine, the repo ships **browser-based front-ends** under
`apps/`, built on **Fabric Rayfin** (React 19 + Vite + Vitest, with Three.js for the industrial apps). The three industrial
apps render live telemetry on a geospatial 3D map, expose per-asset digital twins, and answer
natural-language questions ("Ask Fabric IQ"); the Finance + HR app is a planning front-end with
aggregate-only views, operational SQL proposals/comments and local profile personalization.
They ship **fallback-safe** with synthetic data when no live connection is available. Model aliases
enable attempted live reads; successful authenticated queries are required to establish live data.
Q&A gateway configuration is separate from semantic-model connectivity and must be verified independently.

| Scenario / Domain | App | Semantic Model | Scope |
|-------------------|-----|----------------|-------|
| :wind_face: **Wind Turbine** | [apps/wind-turbine-rayfin](apps/wind-turbine-rayfin/README.md) | `WindTurbine` | Multi-site fleet (world) |
| :sunny: **Solar Farm** | [apps/solar-france-rayfin](apps/solar-france-rayfin/README.md) | `SolarFarm` | Multi-site fleet (France) |
| :oil_drum: **Oil & Gas Refinery** | [apps/refinery-worldwide-rayfin](apps/refinery-worldwide-rayfin/README.md) | `OilGasRefinery` | Multi-site fleet (worldwide) |
| :briefcase: **Enterprise Finance + HR** | [apps/enterprise-finance-hr-rayfin](apps/enterprise-finance-hr-rayfin/README.md) | `EnterpriseFinanceHR` | Finance + workforce planning (aggregate-only) |

**Refinery showcase:** [watch the Refinery Worldwide Rayfin demo video](apps/refinery-worldwide-rayfin/Refinery-video-demo.mp4)

**Industrial app highlights (Wind / Solar / Refinery; not the HR planning app):**

- :globe_with_meridians: **3D globe world map** — real 3D refinery / turbine / plant structures placed at their true lat/lon, colored by live status; drag to rotate, wheel to zoom, click a site to open its asset.
- :cyclone: **Digital Twin hub** — per-asset 3D twin with an editable device graph, live signal meters, and an in-context site report, plus an **Operations & Orders** tab (ontology writeback, responder dispatch, work orders, L1/L2 escalation, and Ask Fabric IQ).
- :test_tube: **Scenario Lab** — compare multiple what-if plans (curtailment / downtime / horizon) against forecast-vs-realised throughput, **import & export Excel / CSV**, and get a **GenAI** recommendation (routed to the Fabric Data Agent when configured, or a grounded offline engine otherwise).
- :speech_balloon: **Ask Fabric IQ** — natural-language Q&A grounded in live telemetry + the ontology; live via the Data Agent or a deterministic offline engine.
- :clapper: **Guided auto-demo** — a scripted, end-to-end incident walkthrough (locate → inspect → analyze → dispatch → ask → report) for stakeholder demos.

**Deploy an app:**
```powershell
cd apps/refinery-worldwide-rayfin
npm install
npm run build:fabric
npx rayfin up            # ships the static app into the Fabric workspace
```

> The remaining domains (Smart Building, Manufacturing, IT Asset, Healthcare) currently ship the
> ontology/deployment layer only — no browser app yet. Each app's `README.md` covers prerequisites,
> getting started, and how to enable real Fabric data.

---

## :toolbox: Additional Tools

| Script | Description |
|--------|-------------|
| `deploy\Send-TelemetrySimulator.ps1` | Sends real-time events to Eventstream (6 domain-specific generators) |
| `deploy\Deploy-BulkImport.ps1` | Batch-imports Lakehouse data into ontology entities |
| `deploy\New-OntologyDomain.ps1` | Scaffolds a new domain with template files |
| `deploy\New-ReportMockup.ps1` | Validates `report.spec.json` against the model and renders the HTML mockup |
| `deploy\Deploy-ReportFromSpec.ps1` | Builds and deploys the PBIR report (or a PBIP project) from the same spec |
| `deploy\Validate-Deployment.ps1` | Post-deploy validation of all 9 Fabric item types |

**Service Principal Authentication:**
```powershell
.\Deploy-Ontology.ps1 -WorkspaceId "guid" -OntologyType Healthcare `
    -ClientId "app-id" -ClientSecret "secret" -TenantId "tenant-id"
```

**CI Pipeline:** Automated validation on push/PR via [GitHub Actions](.github/workflows/ci.yml) — validates folder structure, CSV headers, GQL syntax, PowerShell/Python compilation, and domain registry.

---

## :books: Documentation

| | Document | Description |
|---|----------|-------------|
| :page_facing_up: | [README.md](README.md) | This overview |
| :wrench: | [SETUP_GUIDE.md](SETUP_GUIDE.md) | Prerequisites, tenant settings, step-by-step setup |
| :triangular_ruler: | [SEMANTIC_MODEL_GUIDE.md](SEMANTIC_MODEL_GUIDE.md) | Power BI semantic model configuration |
| :robot: | [AGENTS.md](AGENTS.md) | Multi-agent architecture and Copilot agent definitions |
| :clipboard: | [DEVELOPMENT_PLAN.md](DEVELOPMENT_PLAN.md) | Sprint roadmap and development plan |
| :globe_with_meridians: | [apps/wind-turbine-rayfin/README.md](apps/wind-turbine-rayfin/README.md) | Geo Wind Twin Command Center — browser digital-twin app (WindTurbine) |
| :globe_with_meridians: | [apps/solar-france-rayfin/README.md](apps/solar-france-rayfin/README.md) | Geo Solar Twin Command Center · France — browser digital-twin app (SolarFarm) |
| :globe_with_meridians: | [apps/refinery-worldwide-rayfin/README.md](apps/refinery-worldwide-rayfin/README.md) | Geo Refinery Twin Command Center · Worldwide — browser digital-twin app (OilGasRefinery) |
| :briefcase: | [apps/enterprise-finance-hr-rayfin/README.md](apps/enterprise-finance-hr-rayfin/README.md) | Finance + workforce planning app — aggregate-only views (EnterpriseFinanceHR) |
| :briefcase: | [ontologies/EnterpriseFinanceHR/DATAFLOW_GEN2_GUIDE.md](ontologies/EnterpriseFinanceHR/DATAFLOW_GEN2_GUIDE.md) | HR Dataflow Gen2 templates for curated aggregate-only `bi_*` tables |
| :briefcase: | [ontologies/EnterpriseFinanceHR/HR_DATA_PIPELINE_GUIDE.md](ontologies/EnterpriseFinanceHR/HR_DATA_PIPELINE_GUIDE.md) | HR DataPipeline: ordered load, quality gate, semantic-model refresh |
| :briefcase: | [ontologies/EnterpriseFinanceHR/COWORK_SCENARIO.md](ontologies/EnterpriseFinanceHR/COWORK_SCENARIO.md) | M365 Cowork runbook: business Q&A, spend forecast, PowerPoint deck, Teams review |
| :wind_face: | [docs/WIND_TURBINE_RAYFIN_PLAN.md](docs/WIND_TURBINE_RAYFIN_PLAN.md) | Execution plan for the Rayfin + Three.js wind farm digital twin series |
| :calendar: | [docs/WIND_TURBINE_RAYFIN_ROADMAP.md](docs/WIND_TURBINE_RAYFIN_ROADMAP.md) | Sprint roadmap, milestones, ownership, and KPI tracking for the series |
| :checkered_flag: | [docs/WIND_TURBINE_RAYFIN_TASKBOARD.csv](docs/WIND_TURBINE_RAYFIN_TASKBOARD.csv) | Import-ready backlog for GitHub Projects or task tracking tools |
| :memo: | [docs/BLOG_PART1_RAYFIN_THREEJS_FABRIC.md](docs/BLOG_PART1_RAYFIN_THREEJS_FABRIC.md) | Publish-ready draft for Part 1 of the Rayfin + Three.js series |
| :white_check_mark: | [docs/WIND_TURBINE_RAYFIN_IMPLEMENTATION_CHECKLIST.md](docs/WIND_TURBINE_RAYFIN_IMPLEMENTATION_CHECKLIST.md) | Definition-of-Done and milestone checklist for execution control |
| :inbox_tray: | [docs/WIND_TURBINE_RAYFIN_GITHUB_PROJECT_IMPORT.csv](docs/WIND_TURBINE_RAYFIN_GITHUB_PROJECT_IMPORT.csv) | GitHub Projects import CSV with Sprint 1 pre-set to In Progress |
| :compass: | [docs/WIND_TURBINE_RAYFIN_GITHUB_PROJECTS_IMPORT.md](docs/WIND_TURBINE_RAYFIN_GITHUB_PROJECTS_IMPORT.md) | Field mapping and import procedure for GitHub Projects |
| :rocket: | [docs/WIND_TURBINE_RAYFIN_DEPLOYMENT_MSIT.md](docs/WIND_TURBINE_RAYFIN_DEPLOYMENT_MSIT.md) | Deployment handoff for the MSIT Fabric workspace and Rayfin app identifiers |
| :oil_drum: | [docs/REFINERY_WORLDWIDE_RAYFIN_DEPLOYMENT_MSIT.md](docs/REFINERY_WORLDWIDE_RAYFIN_DEPLOYMENT_MSIT.md) | Deployment handoff for the worldwide refinery geo-twin Rayfin app |
| :movie_camera: | [docs/REFINERY_DEMO_BRIEF.md](docs/REFINERY_DEMO_BRIEF.md) | Refinery demo story, AVEVA and industrial-platform positioning, run-of-show, and readiness checklist |

---

## :scroll: License

MIT

---

<p align="center">
  <sub>Built with :heart: for the Microsoft Fabric community</sub>
</p>