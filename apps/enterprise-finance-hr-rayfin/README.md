# Enterprise Finance + HR Rayfin App

See [ARCHITECTURE.md](ARCHITECTURE.md) for runtime diagrams, the separate semantic-read / SQL-write
paths, personalization storage, component ownership and current security/integration limits.

The group-based access design and current implementation status are documented in [ACCESS-CONTROL-DESIGN.md](ACCESS-CONTROL-DESIGN.md). The published **Administration** tab is a preparation UI only; it does not apply or enforce permissions. Hiding navigation is not data security.

### Appearance preferences

The **Appearance** control selects a color palette, spacing and optional reduced animation;
system reduced-motion settings are always respected. Reset restores the defaults. Preferences
contain only these display choices and are stored in browser localStorage, not by user identity:
accounts using the same browser and origin share them, and they are not synchronized across
browsers or devices. If storage is unavailable, changes remain in memory until reload. These
settings do not affect authorization, data, write-back or the separately rendered Power BI report.

### Personalized views and visuals

The top-right **Personnaliser** button groups the profile selector, Appearance controls and
view/visual customization in one scrollable panel. Close it with its close button, Escape,
or a click outside. The dashboard no longer shows standalone settings panels below its header.
The profile selector applies a local presentation preset: HR, Finance and Planning
show focused navigation; Overview and Admin initially show every tab. These are demo personas,
not authenticated roles. **Personnaliser ma vue** lets each profile choose visible tabs and
summary visuals (KPI cards, overview signals, planning trend and context map). The trend can
use a bar chart or a numeric table over exactly the same series, in Overview and Finance.
The **Disposition & style** section sets summary KPI columns (automatic, two, or four on large
screens), accented/minimal KPI cards, KPI icon visibility and a 150–350px trend histogram height.
These choices are independent for each profile and restored by **Rétablir ce profil**. Small
screens retain responsive columns; source labels, synthetic-data notices and privacy warnings
are never hidden by these options. Histogram height is disabled in table mode or with the trend hidden.
Other page visuals and the embedded Power BI report remain unchanged.

Layouts persist separately per profile in browser localStorage, shared across accounts using
that browser and origin, not synchronized with Entra groups or other devices. The overview
tab and customization controls are always reachable; hiding the active tab returns to Overview.
**Tout afficher** restores all tabs and summary visuals; **Rétablir ce profil** restores its preset.
Following an in-app shortcut to a hidden page reveals its tab. None of these display settings
grants, denies or protects data access, API calls or write-back operations.

**Ordre des onglets** moves visible tabs earlier/later in navigation with keyboard-accessible
arrow buttons. Each profile has its own saved order; changing it does not switch the active page.
Hidden tabs retain their positions and can be shown again to move them. Boundary arrows are
disabled. **Rétablir l’ordre des onglets** resets order only, preserving visibility and visual
settings. JSON backups include order; older version-one backups without it use the standard order.
Invalid or duplicate tab names are dropped and missing tabs are appended automatically.

**Page d’accueil du profil** chooses a visible destination for each profile. It applies on
reload, profile switch and confirmed backup import, without navigating away when edited.
Hiding that destination resets home to Overview. JSON backups include home pages; older
version-one backups without this field use the profile's standard page, or Overview if hidden.
This preference is presentation only, not a role, permission or Power BI report landing page.

**Copier la mise en page d’un profil** copies a source profile's visible tabs, order, home and
visual settings into the currently selected profile only. Uncustomized sources use their default
layout. Preview and confirm before replacing the destination; cancel or changing source/profile
discards the preview. The source and other profiles stay unchanged, as do the global palette,
density and appearance preferences. A hidden current page returns to Overview. Storage failures
are explicitly reported as session-only changes. Copies are local display preferences, never
permissions, identities, business data or Power BI settings.

**Sauvegarder / restaurer**, in the same panel, exports a versioned JSON backup of appearance
and layouts for all five demo profiles. Uncustomized profiles are included with their defaults.
Only known presentation fields are serialized: no business values, KPI comments, identities,
tokens, group memberships, access policies or connection settings. The file remains on the
user's device; there is no upload to Fabric or automatic synchronization.

Import accepts this app's version-1 backup (maximum 64 KiB), validates its structure and
normalizes supported options. Unknown fields/profiles are discarded; numeric values are bounded
and Overview cannot be hidden. A preview is shown before **Appliquer cette sauvegarde** replaces
the appearance and all five profile layouts locally. Cancel and invalid files change nothing.
If browser storage fails, choices apply in memory and the UI warns that persistence is unavailable
or partial. Back up the current layout before replacing it. This does not configure Power BI,
change authorization, or restore any planning data or reviews.

### Security status view

The **Security status** view is available to everyone who can open the app. It is a static,
read-only explanation of the application code, not an admin interface, a live permissions check,
or an enforcement mechanism. It displays no user identities, memberships, or effective roles.
No group mapping is configured and the trusted backend verification and Graph group resolver
are not connected. Navigation can be customized locally; hidden tabs do not protect data or APIs.
The three Rayfin write-back entities grant authenticated users all actions and saved proposals are
shared. Direct SQL, GraphQL and other access paths require separate verification. Power BI, its
semantic model, the Fabric Data Agent, their data sources and any Q&A gateway have independent
permissions and controls. Verify deployed access and source-side privacy separately; use only
synthetic data until appropriate protections are in place.

### Local access-policy preparation — not enforced

The isolated [access-policy evaluator](src/security/access-policy.ts) and its tests model the
proposed functional roles, a union of configured group grants, and default denial. The
**Administration** tab currently has three sections:

- **Groupes Entra** shows three group names observed in a read-only tenant inventory — `AdminGroup`,
  `AdminFabric`, and `FabricAdmin` — and lets a user draft a proposed role for each in browser memory.
  Those names do not establish group ownership or business purpose; no role is preassigned.
- **Utilisateurs** shows an explicit empty state because Graph membership resolution is not connected.
- **Rôles proposés** documents the proposed page and action scopes.

Draft choices are lost on reload. The save button is disabled. This page does not load a current
user's identity, group membership, or effective access and does not create, edit, or remove Entra
groups or members. No group IDs are configured, and nothing in the running app calls the policy
evaluator. Thus the page is an administrative **mock-up**, not an operational admin console.

It does **not** change existing access: authenticated Rayfin users retain the entity permissions
described below. In particular, `policy.manage` is only a future policy capability, not a working
administration endpoint. There are no explicit deny rules; an unknown group or permission grants
nothing in the isolated evaluator. The proposed app-admin role has full page visibility including
the future Administration console, but does not implicitly grant proposal/review data rights, SQL
access, Power BI rights or Entra administration. Fabric workspace Admin is a separate, broadly
privileged role; the application does not infer it from workspace status. A tenant administrator
must explicitly map a trusted app-admin security group before enforcement. Ask Fabric IQ has no
grant in this model; this preparation does not change its existing routing or separately governed
Fabric link.

The staged [server-only Graph group resolver](server/security/graph-group-resolver.ts) is also
unwired: it supplies no backend, token provider, transport, authentication, or access enforcement.
It enumerates the [transitive memberships](https://learn.microsoft.com/en-us/graph/api/user-list-transitivememberof?view=graph-rest-1.0)
of a user, follows validated Graph pagination, and intersects the complete accepted pages with a
server-owned allowlist. It does not depend on group claims, so token group overage and nested
membership are handled by Graph. Bounds, invalid pages, errors, or expiry return `unavailable`.
Unlike [checkMemberGroups](https://learn.microsoft.com/en-us/graph/api/directoryobject-checkmembergroups?view=graph-rest-1.0),
which may silently omit groups the caller cannot evaluate, enumeration returns IDs even when object
details are unavailable. Graph permission coverage cannot be proven from the response: the future
server must establish it independently, including `Member.Read.Hidden` when required, or not use the
result. Microsoft documents `User.Read.All` as the least-privileged application or delegated
permission for another user's memberships; delegated access and hidden memberships may require
additional user permissions. No permissions are requested or changed here.

The trusted server must validate the incoming user token's signature, v2 issuer, tenant, audience,
expiry and user identity, and supply its Entra **user object ID** (`oid`), not Rayfin's opaque `sub`.
The `verified` flag is only a caller assertion, not authentication. It must also obtain a Graph
token for that tenant, ensure sufficient membership visibility, and provide a transport that uses the
requested URL without redirects, cookies or caching and returns unmodified pages. The adapter only
supports the global Graph endpoint and Entra v2 issuer; it deliberately rejects unexpected continuation
query shapes. Graph pagination is not a transactional membership snapshot, so membership changes or
revocation during traversal require a separately designed consistency and revalidation strategy.
These prerequisites and direct-path enforcement must be addressed before any real integration.

The installed Rayfin SDK's embedded authentication returns an opaque session exposing a user ID
and optional role, but not a group list. Its entity decorators support the built-in authenticated
and anonymous roles and policies over `sub`, `email`, and `role`; that is not a verified Entra group
resolver. The app's existing three write-back entities use `@authenticated('*')`. None of this
establishes that a caller belongs to an approved group.

Before any integration, a trusted backend must validate the caller's token (issuer, tenant,
audience, signature, expiration), resolve complete current group membership including nested groups
and claim overage through an authorized service, and fail closed on errors or incomplete results.
Only that backend may construct the evaluator's `verified` context and load the tenant-scoped
group-to-role configuration from a protected, audited store. The TypeScript status is **not** proof
of verification: never accept a browser-supplied context, group list, policy, or decision. Evaluate
and enforce each read, write and command on the server, address revocation and cache invalidation,
and prevent direct Rayfin GraphQL/SQL and other API bypasses before changing existing permissions.
Separately enforce and test Fabric, Power BI, semantic-model, source-data, and AI gateway access;
navigation visibility cannot protect them. Preserve existing data and plan rollback, then test
multiple real identities, group changes, failures and direct access paths before activation.

Production-oriented Rayfin dashboard for aggregate finance and workforce planning. It includes Enterprise Overview, Finance, Workforce, Planning, Exceptions, Graph, and Ask Fabric IQ views. Finance, compensation, attendance, absence, and recruitment are represented only through grouped measures; the app never renders individual salary, absence, attendance, or candidate records. All data is synthetic and contains no PII. The app must not support automated HR decisions.

The intended Fabric workspace is `<workspace-id>`. Its Lakehouse is documented for deployment coordination, not stored in browser configuration. Configure an approved semantic-model connection alias in `.env.local` only after the Enterprise Finance + HR semantic model is deployed; the app uses synthetic aggregate planning data until then.

The semantic model query uses its actual `Budget`, `Actual`, `Forecast`, `Headcount`, `FTE`, `Variance`, and `Variance %` measures. Local synthetic fallbacks demonstrate total compensation, payroll cost per FTE, scheduled/worked/approved/overtime rates, absence rates, requisitions, openings, candidate pipeline, offers, acceptance, and hires without revealing detail rows. The optional Data Agent endpoint must be an authenticated gateway or Fabric-hosted service. RTI is optional. No token, secret, employee data, or personal identifier belongs in a `VITE_` variable.

## Power BI report

The **Power BI** tab securely embeds the published Finance + HR report and includes a direct link as a fallback. Set `VITE_POWERBI_WORKSPACE_ID` and `VITE_POWERBI_REPORT_ID` in a local Vite environment file before building. These public IDs are not credentials; never put tokens or secrets in client configuration. Update the report ID and rebuild if the report is replaced. Without valid IDs the tab explains how to configure it.

Viewers must sign in to Power BI and have access to the report; the app's Fabric session does not itself grant access. Power BI enforces report permissions and any model RLS/OLS. On F0, viewers need a Power BI Pro or PPU license. Browser cookie or popup restrictions can prevent embedded sign-in; use the direct link in that case. The report uses synthetic data and does not include age or sex fields. Select one fiscal period to interpret headcount and FTE snapshots as point-in-time values.

## Ask Fabric IQ

Set `VITE_DATA_AGENT_ID` and `VITE_POWERBI_WORKSPACE_ID` to show a link to the published Fabric Data Agent. The link opens a separate Fabric chat and does not send the app's question to it. Users must sign in and have access to the agent and its data sources. The app's inline chat still needs a separately authenticated gateway; without one it uses the local planning engine. IDs are public configuration, never credentials. Data-agent instructions are not a security boundary: enforce aggregate-only access and small-group suppression at the data source before using real HR data.

Set the optional `VITE_FABRIC_IQ_URL` in `.env.local` and restart or rebuild to try the
Power BI Fabric IQ orchestration gateway first. The app offers approved aggregate questions
about spend, FTE capacity, absence, and recruitment. The browser sends a JSON `POST` with
`credentials: include` and only `{ "question": "…" }` — no planning metrics or HR records.
The gateway must authenticate the session and return a nonblank `answer` string and optional
`evidence` string array. For cross-origin use, allow credentialed CORS from the app origin.

The gateway must enforce aggregate-only access and responses (including evidence), apply
small-group suppression, and not return individual records or produce automated HR decisions.
Leave the URL blank for the existing planning Q&A (Fabric Data Agent via `VITE_DATA_AGENT_URL`,
then the local planning engine). If the IQ gateway fails, the same legacy routing handles the
approved question; the UI names the actual source and indicates the fallback.

### Data Agent MCP gateway: blocked pending privacy controls

This repository does **not** implement the user-delegated Data Agent MCP gateway described
below. Do not point either gateway URL at a Data Agent MCP endpoint, or enable either legacy
gateway route for sensitive HR data on the assumption that the browser enforces privacy.
The legacy Data Agent route accepts free-text questions and sends planning metrics; the IQ
route restricts questions only in the browser and can fall back to that legacy route. Neither
route establishes a per-user Fabric token or validates aggregate-only responses. Leave both
gateway URLs unset to use the explicitly labelled local planning fallback; the separate Fabric
chat link remains governed by Fabric permissions, not by this app's privacy controls.

The published [Data Agent MCP documentation](https://learn.microsoft.com/en-us/fabric/data-science/data-agent-mcp-server)
describes a single discovered tool over streamable HTTP, a Fabric bearer token for
`https://api.fabric.microsoft.com/.default`, and text response blocks. It does not specify a
bounded, verifiable aggregate-result schema with population counts or suppression metadata.
An approved question, an agent instruction, or parsing a CSV from generated text cannot prove
that the answer, citations, or underlying group are safe. The repository's Data Agent definition
binds a Lakehouse containing employee-level tables; its instructions are not an access boundary.
The source semantic model also contains employee-level objects and documents incomplete OLS.
These are repository observations, not a verification of the deployed agent or its permissions.

Before implementing or enabling such a gateway, require all of the following:

1. A reviewed, exclusively aggregate data source with enforced minimum group sizes, suppression
	and protection against differencing/inference; restrict all detail-level data at the source.
	Validate actual deployed permissions and policies, including under each caller's identity.
2. A documented, deterministic response contract for each of the four server-owned questions,
	including trustworthy population counts and suppression state. Reject unknown, malformed,
	unbounded, or unverifiable results; never relay free-form answers, citations, external URLs,
	or files. Synthesize both answer and evidence only from validated, permitted aggregate fields.
3. A pinned published workspace/agent endpoint and exactly one expected tool and input schema,
	verified at MCP discovery; reject endpoint, tool, or schema changes rather than routing elsewhere.
4. Separate Entra registrations and consent for browser-to-gateway access and gateway-to-Fabric
	delegated on-behalf-of access. Validate issuer, audience and delegated claims against Entra
	signing keys; confirm OBO and caller permissions against the actual tenant and published agent.
	Never use a shared CLI identity, fixed token, or credentials in browser configuration.
5. Strict origin allowlisting, request validation, rate limiting, no personal-data or token logging,
	and fail-closed authorization and privacy handling. Test cross-user isolation, denied consent,
	permissions, suppression, inference, unexpected MCP results and fallback locally and in the
	approved environment before deployment.

Until those requirements are demonstrated, do not configure or deploy this integration. The
existing link to the published agent is a separate Fabric experience, not this gateway.

## Planning demo

The **Model inputs** tab shows aggregate model values, or explicitly labels the synthetic fallback. Enter a total budget and FTE target to preview 25%, 50%, 75%, and 100% interpolation between the displayed baseline and that target; save the selected step as a separate proposal. When authenticated, the app reads the latest 20 saved proposals from `ModelInputProposals` and refreshes the list after saving. Only the resulting budget, FTE, source, timestamp and proposal ID are persisted, not the target or interpolation percentage. These are all-period totals, not a period or department edit; FTE is a sum of snapshots, not a point-in-time headcount. The existing Power BI report is not yet connected to this table. Proposals do not alter approved source data or automatically feed the Planning review queue. The Rayfin backend currently grants authenticated users full entity access and does not capture identity or provide audit: synthetic demonstration only, never sensitive data. Production requires server-side authorization, validation, audit and concurrency controls.

The **KPI review** tab captures a snapshot of an aggregate KPI and appends a disposition (`Confirmed`, `Needs review`, or `Correction suggested`) with a required note to the separate Rayfin SQL table `KpiReviewComments`. It records the KPI key, displayed value, source/fallback state, timestamp, and authenticated session subject. Comments are shared with authenticated app users; the app exposes no edit/delete action. This is review metadata, not a correction: it does not change Lakehouse facts, the semantic model, or the Power BI report. No direct Lakehouse or semantic-model write-back is performed. KPI snapshots are all-period aggregates; summed headcount/FTE are not point-in-time measures. The backend policy, schema migration, identity claim mapping, cross-user access, and retention still require verification before treating this as an audit or approval system.

The dashboard retains Enterprise Overview, Finance, Workforce, Planning, KPI review, Model inputs, Exceptions, Graph, Power BI, and Ask Fabric IQ views. Compensation is presented in Finance; Time & Attendance (GTA) is presented in Workforce; and Absence, Recruitment, and Data Quality are presented together in Exceptions. Each view uses grouped measures only, with small absence groups suppressed.

The Workforce tab also includes average base pay per FTE and synthetic aggregate distributions for age bands, gender mix, and socio-professional categories. These are explicitly illustrative demo aggregates: the source employee table contains no age or sex fields, and these cards are not connected to employee-level records. Groups below five are suppressed; do not use the figures for employment decisions.

The **Planning** view provides a guided, aggregate-only demonstration: establish the baseline, compare a synthetic budget/capacity assumption against the forecast, then submit it for a recorded human review. It is the primary showcase flow for this domain. The Graph view is a semantic relationship map of the governed planning context, not a people or compensation graph. The RTI dashboard and Eventhouse remain optional operational extensions for freshness and exception monitoring; they are not required for the Finance + HR planning story.

When opened inside an authenticated Fabric host, the Planning review queue offers three write-back paths through Rayfin `PlanningScenario` and `PlanningReview`: save/update an aggregate draft, submit it to the Finance + HR review queue, or record a human disposition (`Proceed`, `Revise`, or `Defer`) with an optional/required aggregate note. Standalone previews remain read-only. The payload contains synthetic, grouped budget/FTE assumptions only; reviewer identity is deliberately not captured, so this is a planning-demo write-back and not an audit or approval system. The existing `PlanningScenario`, `PlanningReview`, and `ModelInputProposal` entities retain their broad authenticated-user permissions. The new `KpiReviewComment` entity has a create policy matching the session subject to `reviewerId`, authenticated read access, and no app update/delete action. The actual identity-claim mapping and cross-user behavior still require an authenticated runtime test. Production use requires independently reviewed authorization and retention policies for the Rayfin backend.

Run `npm install`, then `npm run dev`, `npm test -- --run`, or `npm run build`.