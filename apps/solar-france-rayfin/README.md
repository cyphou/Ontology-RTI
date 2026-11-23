
# Solar France Rayfin App

> **Geo Solar Twin Command Center · France** — an ontology-grounded, 3D digital-twin
> command center for multi-site solar fleets across France, built on Fabric Rayfin
> (React 19 + Vite + Three.js + Vitest).

This app visualizes live solar telemetry on a 3D geospatial map of France, exposes
per-plant digital twins, forecasts power output, writes operational notes back to the
Fabric ontology, and answers natural-language questions ("Ask Fabric IQ"). The command
center also prioritizes PV-array incidents, provides an array-to-grid schematic, coordinates
field repair orders, compares tariff-aware generation scenarios, and records governed
simulation approval decisions. It ships fallback-safe: with no Fabric connection configured it
runs on a synthetic telemetry generator, and it lights up real data the moment the connection
aliases are set.

See [ROADMAP.md](ROADMAP.md) for shipped capabilities and the forward plan, and
[AGENTS.md](AGENTS.md) for build/agent guidance.


## Fabric connectivity

The app talks to Microsoft Fabric through three seams, all managed by the Rayfin CLI and
all fallback-safe:

| Seam | Files | Activation | Fallback when unset |
|------|-------|------------|---------------------|
| **Fabric host + client** | `src/lib/fabric-client.ts`, `src/fabric.generated.ts`, `fabric.yaml` | Provisioned by `rayfin` (workspace / item / tenant IDs land in `.env.local`); `getFabricClient()` proxies to the Fabric host via `postMessage` | Client no-ops locally |
| **Live telemetry** | `src/services/live-telemetry.service.ts` | Set `VITE_LIVE_TELEMETRY_MODEL` to the deployed **SolarFarm** semantic model — DAX (Direct Lake over the Lakehouse) pulls real plant readings | Synthetic `buildFarm()` generator |
| **Power BI Fabric IQ** | `src/App.tsx` | Set `VITE_FABRIC_IQ_URL` to an approved orchestration gateway; Ask Fabric IQ tries it first | Legacy Ask routing |
| **Data Agent** | `src/services/data-agent.service.ts` | Set `VITE_DATA_AGENT_URL` for Scenario Lab and legacy Ask routing | Ontology-grounded engine, then local engine; quick operational prompts use the local fast path |

Set the optional `VITE_FABRIC_IQ_URL` in `.env.local` and restart or rebuild. The browser sends
an authenticated JSON `POST` with `credentials: include` and only `{ "question": "…" }`;
it does not attach telemetry or metrics. The gateway must authenticate the session and return
`{ "answer": "nonblank text", "evidence": ["optional source note"] }`. For cross-origin use,
allow credentialed CORS from the app origin. Do not put credentials in any `VITE_` variable.

Answers label **Power BI Fabric IQ**, **Fabric Data Agent**, **Ontology-grounded engine**, or
**Local engine** as the source, and indicate when the IQ gateway failed and legacy routing took over.
Scenario Lab is unchanged. Telemetry remains **simulated** until `VITE_LIVE_TELEMETRY_MODEL` is set.

> `fabric.yaml` and `src/fabric.generated.ts` are intentionally empty stubs until a real
> semantic-model connection is wired — this is by design, not a missing step. The Rayfin
> host IDs in `.env.local` are what connect the running app to its Fabric workspace.


## Prerequisites

1. **Node.js (v22)**: Download and install from https://nodejs.org/dist/v22.22.2/node-v22.22.2-x64.msi
2. **GitHub Copilot CLI**: Refer to https://github.com/github/copilot-cli
3. **Azure CLI**: Install from https://learn.microsoft.com/en-us/cli/azure/install-azure-cli?view=azure-cli-latest. After installation, run `az login` to sign in to your Azure account.


## Getting started

1. **Install dependencies**: `npm install`
2. **Provision / refresh the Fabric host** (optional for local dev): `rayfin env` writes the
   workspace / item / tenant IDs into `.env.local`.
3. **Run the app**: `npm run dev`, then open http://localhost:5173.
4. **Run the tests**: `npm test` (Vitest).
5. **Build for Fabric**: `npm run build:fabric`.
6. **Deploy**: `rayfin up`.
7. **Open the Fabric shell**: open the artifact in the Fabric portal and append
   `&devUri=http://localhost:5173` to preview local changes inside the host.


## Enabling real Fabric data

Add the connection aliases to `.env.local` (they are read via `import.meta.env`):

```dotenv
# Real plant telemetry from the deployed SolarFarm semantic model
VITE_LIVE_TELEMETRY_MODEL=<semantic-model-name-or-dataset-id>

# Real natural-language answers from the deployed Fabric Data Agent
VITE_DATA_AGENT_URL=<data-agent-endpoint>
```

With neither set, the app is fully functional on synthetic data — no Fabric round-trips.

## RTI + Ontology demo

The SolarFarm deployment creates the end-to-end real-time path:

```text
Custom App Eventstream -> SolarTelemetryRaw (Bronze)
                       -> Update Policy -> ArrayReading (curated telemetry)
                                        -> ArrayTelemetry (Ontology time series)
```

`Deploy-KqlTables.ps1` also seeds the six RTI tables. The raw stream table has a 3-day retention
window; curated RTI tables keep 30 days with a 7-day hot cache. The update policies are
non-transactional so a transformation issue cannot block raw event ingestion. They only project
the incoming event, which keeps them compatible with Kusto streaming ingestion.

Deploy the domain into a Fabric workspace:

```powershell
.\Deploy-Ontology.ps1 -WorkspaceId "<workspace-id>" -OntologyType SolarFarm
```

In the deployed `SolarFarmTelemetryStream` Eventstream, open the **Custom App** source and copy its
connection string. Paste it directly into a secure prompt; never commit it or write it to a dotenv
file. In a PowerShell session:

```powershell
$secret = Read-Host "Eventstream Custom App connection string" -AsSecureString
$ptr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secret)
try { $connection = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr) }
finally { [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr) }
.\deploy\Send-TelemetrySimulator.ps1 -ConnectionString $connection -OntologyType SolarFarm -EventCount 300 -IntervalMs 500
Remove-Variable connection, secret
```

The simulator chooses valid array, plant and sensor IDs and respects each sensor's CSV thresholds.
Live events flow into `SolarTelemetryRaw`; the Update Policies fan them out to the RTI dashboard
and the ontology's `ArrayTelemetry` time series. The app's live-telemetry panel reads the
Direct Lake semantic model; it does not send events to the Eventstream.

> `FactEnergyProduction.csv` contains only one distinct date. The live chart comes from the
> Eventstream-backed `ArrayTelemetry` table; do not interpret the CSV seed as a historical trend.


## Related

- [IQ Ontology Accelerator](../../README.md) — parent repo (7 ontology domains + deployment engine)
- [Wind Turbine Rayfin App](../wind-turbine-rayfin/README.md) — Geo Wind Twin (WindTurbine model)
- [Refinery Worldwide Rayfin App](../refinery-worldwide-rayfin/README.md) — Geo Refinery Twin (OilGasRefinery model)
- [ROADMAP.md](ROADMAP.md) — shipped capabilities and forward plan


## Need help?

If you have any questions or run into any problems, please [file an issue](../../issues) on this repository.