# Enterprise Finance + HR — Application Architecture

Updated: 2026-12-03. Describes the implemented application, not a production security certification.

## 1. Runtime layers and data boundaries

The React 19 / Vite application is an aggregate planning and review front-end, not an industrial
3D digital twin. Its semantic-model reads, operational SQL writes and browser preferences are
three independent paths. Writing a proposal or comment does **not** update approved facts,
the Direct Lake model or the existing Power BI report.

```mermaid
flowchart TB
    User[User] --> UI[React application / Fabric static hosting]
    UI --> Read[Planning metrics service]
    Read --> SDK[Fabric app-data client / configured model alias]
    SDK --> Model[Power BI semantic model / DAX aggregates]
    Model --> Lake[Lakehouse / Direct Lake source tables]
    Read --> Fallback[Synthetic aggregates / explicit fallback or error state]

    UI --> Auth[Fabric embedded authentication / Rayfin session]
    Auth --> API[Rayfin data API / generated entity permissions]
    API --> SQL[(Operational SQL database)]

    UI --> Prefs[Personalization services]
    Prefs --> Browser[(Browser localStorage)]
    Prefs <--> JSON[Versioned JSON settings file / user confirmation]

    UI --> Report[Embedded or linked Power BI report / separate access]
    UI --> Agent[Published Fabric Data Agent link / separate chat]
    UI -. optional configuration .-> Gateway[Approved Q&A gateway / independent authorization]
```

There is deliberately **no SQL-to-model or SQL-to-Lakehouse write-back arrow** in this architecture.
No synchronization, merge-to-approved-facts job or comment-table binding to the report is implemented.

## 2. Component responsibilities

| Layer | Implementation | Responsibility |
|---|---|---|
| Application shell | [src/App.tsx](src/App.tsx) | Navigation, active profile, aggregate data state and page composition |
| Semantic reads | [src/services/planning-metrics.service.ts](src/services/planning-metrics.service.ts) | DAX query for budget, actual, forecast, headcount, FTE and variances |
| Fabric access | [src/lib/fabric-client.ts](src/lib/fabric-client.ts) | Configured Fabric app-data client |
| Write-back session | [src/services/planning-writeback.service.ts](src/services/planning-writeback.service.ts) | Embedded authentication, scenario and review operations |
| KPI comments | [src/components/KpiReviewPanel.tsx](src/components/KpiReviewPanel.tsx), [src/services/kpi-review.service.ts](src/services/kpi-review.service.ts) | Capture a displayed aggregate value, disposition and note; reload latest 50 comments by KPI |
| Entity registration | [rayfin/data/schema.ts](rayfin/data/schema.ts) | Typed Rayfin schema and entity list |
| Personalization entry | [src/components/PersonalizationMenu.tsx](src/components/PersonalizationMenu.tsx) | Top-right button and dismissible settings panel |
| Appearance | [src/services/appearance-preferences.service.ts](src/services/appearance-preferences.service.ts) | Palette, density, spacing, rounding, reduced motion and selected demo profile |
| Profile layouts | [src/services/view-customization.service.ts](src/services/view-customization.service.ts) | Visible tabs, order, home page, visual visibility, card style and histogram height |
| Layout copy | [src/components/ProfileLayoutCopy.tsx](src/components/ProfileLayoutCopy.tsx) | Preview and confirmed copy into the current profile; no global appearance changes |
| Settings transfer | [src/services/personalization-transfer.service.ts](src/services/personalization-transfer.service.ts) | Whitelisted version-1 JSON export/import, normalization and file limits |
| Q&A routing | [src/services/data-agent.service.ts](src/services/data-agent.service.ts) | Optional gateway routes and explicitly labelled local planning answers |

## 3. Read path and synthetic content

1. A configured semantic-model alias enables an aggregate DAX query through the Fabric client.
2. A valid response produces `live` planning metrics. No alias produces `fallback`; query failure
   produces `error` with explicitly synthetic metrics. A configured alias alone does not prove connectivity.
3. Planning metrics cover the enterprise across all periods. Headcount and FTE are sums of
   snapshots, not point-in-time workforce counts.
4. Other illustrative workforce distributions, compensation and planning-series visualizations
   remain synthetic/derived demo content; a live planning-metrics response does not make every card live.
5. The Power BI report is rendered separately and retains its own filters, visuals and permissions.
   Browser personalization does not modify its definition.

## 4. Operational SQL write-back

| Entity / SQL table | Payload and lifecycle | Declared data API permissions |
|---|---|---|
| `PlanningScenario` / `PlanningScenarios` | Synthetic assumptions and draft/review state; not an approved budget | All actions for authenticated users |
| `PlanningReview` / `PlanningReviews` | Human disposition and rationale for a scenario; no verified reviewer identity captured by this workflow | All actions for authenticated users |
| `ModelInputProposal` / `ModelInputProposals` | Proposed enterprise-wide budget/FTE values; separate from source facts | All actions for authenticated users |
| `KpiReviewComment` / `KpiReviewComments` | Observed value, KPI, source state, scope, disposition, note, session user ID and client timestamp | Authenticated read; create constrained by `claims.sub == reviewerId`; no declared update/delete action |

The KPI entity is defined in [rayfin/data/KpiReviewComment.ts](rayfin/data/KpiReviewComment.ts).
The browser validates supported KPI/status values and note length before submitting. That validation
is **not** a server-side business-rule boundary. Values, labels and timestamps are browser-supplied;
this is not a tamper-proof audit trail or an authoritative approval system. The session user ID is
not asserted to be an Entra object ID. Claim mapping and cross-user behavior still require runtime tests.

The UI blocks duplicate submissions while a save is pending, preserves drafts on save failure and
distinguishes a successful write from a subsequent history-read failure. It ignores stale history
responses after switching KPI. These controls do not establish network-level idempotency.

## 5. Personalization state

```mermaid
flowchart LR
    Panel[Personnaliser panel] --> Appearance[Global appearance + selected demo profile]
    Panel --> Layouts[Five independent profile layouts]
    Appearance --> A[(northstar-planning.appearance.v1)]
    Layouts --> B[(northstar-planning.views.v1)]
    Layouts --> Copy[Preview / copy source layout to current profile]
    Appearance --> Export[Whitelisted JSON export]
    Layouts --> Export
    Import[JSON import / size and version checks] --> Preview[Normalized preview / explicit confirmation]
    Preview --> Appearance
    Preview --> Layouts
```

- Profiles are Overview, HR, Finance, Planning and Admin **demo presentation presets**, not roles.
- The home page must be visible; hiding it resets home to Overview. Overview cannot be hidden.
- Moving tabs does not change the active page. A shortcut to a hidden page reveals its tab.
- Layout copying changes only the destination profile after confirmation; other profiles and
  global appearance remain unchanged. Global settings import replaces all profile layouts and appearance.
- Settings are shared by accounts using the same browser and origin, not keyed to identity or
  synchronized to Entra, SQL or other devices. Storage failures are reported; changes can remain session-only.
- Export contains only presentation settings, no business data, KPI comments, identities, tokens,
  connections or permissions. Import accepts the versioned format up to 64 KiB, normalizes values,
  discards unknown fields and requires confirmation. No settings upload to Fabric occurs.

## 6. Security and integration status

The Administration screen is a local **mock-up**. The access-policy evaluator and server-side
Graph resolver are preparation artifacts, not connected authorization enforcement. Hiding tabs,
selecting Admin or copying an Admin layout does not grant, revoke or protect any data access.
Fabric item access, Rayfin API permissions, direct SQL access, Power BI RLS/OLS and Data Agent
source permissions are independent controls. See [ACCESS-CONTROL-DESIGN.md](ACCESS-CONTROL-DESIGN.md).

The published Data Agent link opens a separate Fabric chat. Inline Q&A uses its configured gateway
or local fallback; publishing an agent does not wire that gateway. Any gateway must enforce caller
permissions and aggregate-only access server-side. Agent instructions alone do not secure detailed HR tables.

Use synthetic data only until server-side validation, access controls, retention, concurrency,
identity mapping and direct-path isolation have been independently implemented and tested.

## 7. Deployment and verification boundaries

- Deploy/load the domain's Lakehouse and semantic model separately from the Rayfin application.
- Rayfin database apply generates the data API configuration and applies entity schema/permissions.
  It is distinct from static frontend deployment; avoid destructive schema options.
- Static deployment publishes the built UI only. It does not configure model credentials, group
  mappings, gateway integrations, report data sources or SQL-to-Lakehouse synchronization.
- Vitest and strict TypeScript validate local behavior. Local browser tests use synthetic fallback;
  they do not prove authenticated SQL writes or multi-user isolation in Fabric.
- The latest frontend deployment succeeded, but end-to-end KPI submission and cross-user policy
  verification remain pending an authenticated Fabric browser session.
