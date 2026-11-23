import { useState } from "react";
import "./wind-fleet-dashboard.css";

type Status = "healthy" | "warning" | "alarm";
type Reading = { id: string; siteId: string; siteName: string; powerKw: number; windMs: number; status: Status };
type DashboardProps = { readings: Reading[]; fromFabric: boolean };
type Destination = "map" | "report" | "powerbi" | "ask";

const statusNames: Record<Status, string> = { healthy: "Healthy", warning: "Warning", alarm: "Alarm" };
const statuses = ["healthy", "warning", "alarm"] as const;
const number = new Intl.NumberFormat("en", { maximumFractionDigits: 1 });

function fleetMetrics(readings: Reading[]) {
    const powerKw = readings.reduce((sum, turbine) => sum + turbine.powerKw, 0);
    const avgWind = readings.length ? readings.reduce((sum, turbine) => sum + turbine.windMs, 0) / readings.length : null;
    return { powerKw, avgWind, alarms: readings.filter((turbine) => turbine.status === "alarm").length };
}

function groupByFarm(readings: Reading[]) {
    const groups = new Map<string, { id: string; name: string; readings: Reading[] }>();
    for (const turbine of readings) {
        const farm = groups.get(turbine.siteId) ?? { id: turbine.siteId, name: turbine.siteName, readings: [] };
        farm.readings.push(turbine);
        groups.set(farm.id, farm);
    }
    return [...groups.values()].map((farm) => ({ ...farm, ...fleetMetrics(farm.readings) }));
}

function FleetKpis({ readings }: Pick<DashboardProps, "readings">) {
    const { powerKw, avgWind, alarms } = fleetMetrics(readings);
    const cards = [
        { label: "Average wind speed", value: avgWind === null ? "—" : number.format(avgWind), unit: avgWind === null ? "" : "m/s", detail: "Mean across turbines" },
        { label: "Power output", value: number.format(powerKw / 1000), unit: "MW", detail: "Combined snapshot output" },
        { label: "Turbines in scope", value: number.format(readings.length), unit: "", detail: "With telemetry in this view" },
        { label: "Turbines in alarm", value: number.format(alarms), unit: "", detail: "Current status in this view" },
    ];
    return <dl className="wind-kpis">{cards.map(({ label, value, unit, detail }) => (
        <div key={label} className="wind-panel wind-kpi">
            <dt>{label}</dt><dd>{value}{unit && <span> {unit}</span>}</dd><p>{detail}</p>
        </div>
    ))}</dl>;
}

function SourceBadge({ fromFabric }: Pick<DashboardProps, "fromFabric">) {
    return <span className="wind-source" data-fabric={fromFabric}>{fromFabric ? "Fabric telemetry" : "Simulated telemetry"}</span>;
}

export function WindVision({ readings, fromFabric, onNavigate }: DashboardProps & { onNavigate: (view: Destination) => void }) {
    const farms = groupByFarm(readings).sort((a, b) => (b.avgWind ?? 0) - (a.avgWind ?? 0));
    const strongest = farms[0];
    return <div className="wind-dashboard">
        <section className="wind-hero" aria-labelledby="wind-vision-title">
            <svg className="wind-horizon" viewBox="0 0 640 310" preserveAspectRatio="xMaxYMid slice" aria-hidden="true">
                <path d="M0 235 Q170 211 320 242 T640 226 V310 H0Z" fill="#aedcf3" />
                <path d="M0 274 Q190 235 360 264 T640 244 V310 H0Z" fill="#7bc2e6" />
                <path d="M100 121 C250 18 415 108 624 40 M200 159 C324 91 487 154 628 90 M247 192 C382 131 500 204 637 145" fill="none" stroke="#fff" strokeWidth="2" opacity=".8" />
                {[[428, 142, 1], [543, 127, 1.3], [614, 179, .65]].map(([x, y, scale]) => (
                    <g key={x} transform={`translate(${x} ${y}) scale(${scale})`} fill="#fff" stroke="#468caf" strokeWidth="1.5">
                        <path d="M-3 1 -5 102 5 102 3 1Z" />
                        <path d="M0 0 -11 -56 -2 -67 4 -5Z M0 0 53 24 55 35 4 5Z M0 0 -42 37 -53 33 -5 0Z" />
                        <circle r="5" />
                    </g>
                ))}
            </svg>
            <div className="wind-hero-copy">
                <p className="wind-eyebrow">Wind Turbine · Fleet overview</p>
                <h2 id="wind-vision-title">Vision Vent</h2>
                <p>See how the wind is moving across the fleet, where power is being generated, and which turbines need attention.</p>
                <SourceBadge fromFabric={fromFabric} />
                <div className="wind-actions">
                    <button className="wind-primary" type="button" onClick={() => onNavigate("powerbi")}>Open Power BI report <span aria-hidden="true">→</span></button>
                    <button type="button" onClick={() => onNavigate("report")}>Open fleet report <span aria-hidden="true">→</span></button>
                    <button type="button" onClick={() => onNavigate("map")}>Explore 3D map</button>
                </div>
            </div>
        </section>
        <FleetKpis readings={readings} />
        <div className="wind-vision-details">
            <section className="wind-panel">
                <p className="wind-eyebrow">Wind across the fleet</p>
                <h3>{strongest ? `${strongest.name} has the strongest average wind` : "No farm readings available"}</h3>
                {strongest && <p>{number.format(strongest.avgWind ?? 0)} m/s in the latest snapshot · {farms.length} reporting wind {farms.length === 1 ? "farm" : "farms"}.</p>}
            </section>
            <section className="wind-panel">
                <p className="wind-eyebrow">Fabric IQ</p>
                <h3>Go beyond the snapshot</h3>
                <p>Ask a follow-up about wind trends or compare performance across sites.</p>
                <button className="wind-link" type="button" onClick={() => onNavigate("ask")}>Open Ask Fabric IQ <span aria-hidden="true">→</span></button>
            </section>
        </div>
    </div>;
}

export function WindFleetReport({ readings, fromFabric, onInspect }: DashboardProps & { onInspect: (id: string) => void }) {
    const [selectedFarm, setFarm] = useState("");
    const [status, setStatus] = useState("");
    const farms = groupByFarm(readings);
    const farm = farms.some(({ id }) => id === selectedFarm) ? selectedFarm : "";
    const filtered = readings.filter((turbine) => (!farm || turbine.siteId === farm) && (!status || turbine.status === status));
    const ranking = groupByFarm(filtered).sort((a, b) => b.powerKw - a.powerKw);
    const maxPower = ranking[0]?.powerKw ?? 0;
    const rows = [...filtered].sort((a, b) => b.windMs - a.windMs || a.id.localeCompare(b.id));
    return <div className="wind-dashboard wind-report">
        <header className="wind-report-head">
            <div><p className="wind-eyebrow">Wind Turbine · Report canvas</p><h2>Wind fleet report</h2>
                <p>Compare farm output and drill into the latest turbine readings.</p></div>
            <SourceBadge fromFabric={fromFabric} />
        </header>
        <div className="wind-report-layout">
            <aside className="wind-panel wind-filters" aria-label="Report filters">
                <h3>Filters</h3>
                <label>Wind farm<select value={farm} onChange={(event) => setFarm(event.target.value)}>
                    <option value="">All farms</option>
                    {[...farms].sort((a, b) => a.name.localeCompare(b.name)).map(({ id, name }) => <option key={id} value={id}>{name}</option>)}
                </select></label>
                <label>Turbine status<select value={status} onChange={(event) => setStatus(event.target.value)}>
                    <option value="">All statuses</option>
                    {statuses.map((value) => <option key={value} value={value}>{statusNames[value]}</option>)}
                </select></label>
                <button type="button" disabled={!farm && !status} onClick={() => { setFarm(""); setStatus(""); }}>Clear filters</button>
            </aside>
            <div className="wind-report-canvas">
                <FleetKpis readings={filtered} />
                {!filtered.length ? <p className="wind-panel" role="status">No turbines match these filters.</p> : <>
                    <div className="wind-charts">
                        <section className="wind-panel">
                            <h3>Power output by farm</h3><p>MW · sorted by output</p>
                            <ul className="wind-bars">{ranking.map((row) => (
                                <li key={row.id}>
                                    <button type="button" aria-label={`${row.name}, ${number.format(row.powerKw / 1000)} MW`}
                                        aria-pressed={farm === row.id} onClick={() => setFarm(farm === row.id ? "" : row.id)}>
                                        <span>{row.name}</span><strong>{number.format(row.powerKw / 1000)} MW</strong>
                                        <span className="wind-bar" aria-hidden="true"><i style={{ width: `${maxPower > 0 ? Math.max(0, row.powerKw / maxPower * 100) : 0}%` }} /></span>
                                    </button>
                                </li>
                            ))}</ul>
                        </section>
                        <section className="wind-panel">
                            <h3>Turbine health</h3><p>Current status · turbine count</p>
                            <ul className="wind-health">{statuses.map((value) => (
                                <li key={value}><span className="wind-status" data-status={value}>{statusNames[value]}</span>
                                    <strong>{filtered.filter((turbine) => turbine.status === value).length}</strong></li>
                            ))}</ul>
                        </section>
                    </div>
                    <section className="wind-panel">
                        <h3>Turbine readings</h3><p>Sorted by wind speed · select a turbine to open its digital twin.</p>
                        <div className="wind-table-wrap" tabIndex={0} role="region" aria-label="Turbine readings">
                            <table>
                                <thead><tr>{["Turbine", "Wind farm", "Wind (m/s)", "Power (kW)", "Status"].map((heading) => <th key={heading} scope="col">{heading}</th>)}</tr></thead>
                                <tbody>{rows.map((row) => <tr key={row.id}>
                                    <th scope="row"><button className="wind-link" type="button" onClick={() => onInspect(row.id)}>{row.id}</button></th>
                                    <td>{row.siteName}</td><td>{number.format(row.windMs)}</td><td>{number.format(row.powerKw)}</td>
                                    <td><span className="wind-status" data-status={row.status}>{statusNames[row.status]}</span></td>
                                </tr>)}</tbody>
                            </table>
                        </div>
                    </section>
                </>}
            </div>
        </div>
    </div>;
}
