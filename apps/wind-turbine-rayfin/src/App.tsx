//-----------------------------------------------------------------------
// <copyright company="Microsoft Corporation">
//        Copyright (c) Microsoft Corporation.  All rights reserved.
//        Licensed under the MIT license. See LICENSE file in the project root for full license information.
// </copyright>
//-----------------------------------------------------------------------

import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode, type PointerEvent as ReactPointerEvent, type WheelEvent as ReactWheelEvent } from "react";
import { isLocalDemoMode } from "@/lib/local-demo-mode";
import { WindFleetReport, WindVision } from "@/components/wind-fleet-dashboard";
import { PowerBIReport } from "@/components/powerbi-report";
import "@/components/wind-ask-copilot.css";
import * as THREE from "three";
import {
    answerQuestion,
    askOntology,
    createTurbineDevice,
    deleteTurbineDevice,
    ensureTurbineDevices,
    ensureOntologySites,
    ensureSignalThresholds,
    listTurbineDevices,
    listSignalThresholds,
    recentDispatchNotes,
    recentMaintenanceOrders,
    saveDispatchNote,
    saveMaintenanceOrder,
    type DispatchNoteRecord,
    type MaintenanceOrderRecord,
    type SignalThresholdRecord,
    type TurbineDeviceRecord,
    updateTurbineDevice,
} from "@/services/ontology-data.service";
import { isDataAgentConfigured, queryDataAgent, testDataAgentConnection, type DataAgentConnectionResult } from "@/services/data-agent.service";
import { queryFabricIq } from "../../shared/fabric-iq";
import {
    fetchLiveTelemetry,
    fetchAnomalyScores,
    fetchPowerHistory,
    isLiveTelemetryConfigured,
    type LiveTelemetrySnapshot,
} from "@/services/live-telemetry.service";
import { classifyAskIntent, normalizeAskQuestion } from "@/services/ask-routing.service";
import { canManageDispatch, normalizeOperatorRole, type OperatorRole } from "@/services/operator-role.service";
import { HISTORY_WINDOWS, historyPointLimit, type HistoryWindow } from "@/services/history-window.service";
import {
    buildMissionChallenge,
    buildMissionReport,
    buildEscalationTimeline,
    pushMissionRun,
    summarizeMissionRun,
    summarizeResponderAvailability,
    slaUrgency,
    demoNarration,
    type DemoScriptStepId,
    type EscalationStage,
    type MissionReport,
    type MissionReportEvent,
} from "@/services/demo-experience.service";
export {
    buildMissionChallenge,
    buildMissionReport,
    buildEscalationTimeline,
    pushMissionRun,
    summarizeMissionRun,
    summarizeResponderAvailability,
    slaUrgency,
    demoNarration,
    narrateStep,
    getDemoManifest,
    WIND_DEMO_MANIFEST,
    SOLAR_DEMO_MANIFEST,
    REFINERY_DEMO_MANIFEST,
    DEMO_MANIFESTS,
    DEMO_STEP_ORDER,
} from "@/services/demo-experience.service";
export type {
    DemoScriptStepId,
    EscalationStage,
    EscalationTimelineEntry,
    EscalationTimelineState,
    MissionChallengeInput,
    MissionChallengeObjective,
    MissionChallengeResult,
    MissionReport,
    MissionReportEvent,
    MissionReportInput,
    MissionRunSummary,
    ResponderAvailabilityInput,
    ResponderAvailabilitySummary,
    SlaUrgency,
    DemoNarration,
    DomainDemoManifest,
    DemoManifestStep,
} from "@/services/demo-experience.service";
import { SceneErrorBoundary } from "@/components/SceneErrorBoundary";
import { isTeamsAlertConfigured, postTeamsAlert } from "@/services/teams-alert.service";
// Bundle scenes with the app so navigating to them needs no late chunk fetch.
import WindFarmScene from "@/scenes/WindFarmScene";
import TurbineTwinScene, { type TwinPartKey } from "@/scenes/TurbineTwinScene";

type TurbineStatus = "healthy" | "warning" | "alarm";

type TurbineTelemetry = {
    id: string;
    siteId: string;
    siteName: string;
    latitude: number;
    longitude: number;
    x: number;
    z: number;
    powerKw: number;
    windMs: number;
    nacelleTempC: number;
    vibrationMmS: number;
    status: TurbineStatus;
};

type WindSite = {
    id: string;
    name: string;
    country: string;
    lat: number;
    lon: number;
    turbineCount: number;
    capacityMw: number;
};

type TwinPartLayer = {
    key: TwinPartKey;
    title: string;
    property: string;
    value: string;
    status: TurbineStatus;
    note: string;
};

export type TwinDeviceKey =
    | "rotor.pitch-control"
    | "rotor.hub-bearing"
    | "nacelle.generator"
    | "nacelle.converter"
    | "drivetrain.gearbox"
    | "drivetrain.main-shaft"
    | "base.transformer"
    | "base.control-cabinet";

export type TwinDeviceNode = {
    key: TwinDeviceKey;
    component: TwinPartKey;
    label: string;
    property: string;
    unit: string;
    note: string;
    anchor: [number, number, number];
    lookAt: [number, number, number];
    offset: [number, number, number];
    zoom: number;
    value: (t: TurbineTelemetry) => string;
    status: (t: TurbineTelemetry) => TurbineStatus;
};

type TwinDeviceDraft = {
    label: string;
    property: string;
    unit: string;
    note: string;
    zoom: string;
    sortOrder: string;
    anchor: string;
    lookAt: string;
    offset: string;
};

type AskResult = {
    source: "powerbi-iq" | "work-iq" | "fabriciq" | "ontology" | "local";
    summary: string;
    generatedAt: string;
    queryText?: string;
    confidence?: number;
    evidence?: string[];
    transport?: "legacy" | "mcp";
    fallbackReason?: string;
    cacheHit?: boolean;
};

type AskSource = "auto" | "fabric-iq" | "work-iq";

type AskHistoryEntry = {
    at: string;
    question: string;
    source: AskResult["source"];
    transport?: AskResult["transport"];
    latencyMs: number;
    cacheHit: boolean;
    fallbackReason?: string;
};

const ASK_CACHE_TTL_MS = 30_000;
const ASK_HISTORY_MAX = 8;

export const STATUS_COLORS: Record<TurbineStatus, string> = {
    healthy: "#58d68d",
    warning: "#ffd166",
    alarm: "#ef476f",
};

const STATUS_TEXT_COLORS: Record<TurbineStatus, string> = {
    healthy: "var(--wind-healthy)",
    warning: "var(--wind-warning)",
    alarm: "var(--wind-alarm)",
};

export const SITE_COLORS = ["#b8c1cc", "#9ea9b6", "#8b97a5", "#788493", "#666f7d", "#555d6a"];
const SITE_CHART_COLORS = ["#075985", "#1778a8", "#287d98", "#365e82", "#426a73", "#536e8b"];

const SITES: WindSite[] = [
    { id: "SITE-TX", name: "Panhandle Ridge", country: "US", lat: 35.2, lon: -101.9, turbineCount: 6, capacityMw: 4.8 },
    { id: "SITE-DK", name: "Jutland Coast", country: "DK", lat: 56.4, lon: 8.8, turbineCount: 5, capacityMw: 5.1 },
    { id: "SITE-IN", name: "Gujarat Flats", country: "IN", lat: 22.6, lon: 69.7, turbineCount: 7, capacityMw: 3.9 },
    { id: "SITE-GB", name: "Moray Belt", country: "GB", lat: 57.8, lon: -3.9, turbineCount: 4, capacityMw: 6.2 },
    { id: "SITE-MA", name: "Tarfaya Wind Zone", country: "MA", lat: 27.9, lon: -12.9, turbineCount: 5, capacityMw: 4.6 },
    { id: "SITE-BR", name: "Sergipe Shore", country: "BR", lat: -10.9, lon: -37.1, turbineCount: 4, capacityMw: 4.3 },
];

export function seededRand(seed: number) {
    const s = Math.sin(seed) * 10000;
    return s - Math.floor(s);
}

type DemoScriptStep = {
    id: DemoScriptStepId;
    label: string;
    detail: string;
    action: () => Promise<unknown> | void;
};

export function projectLonToX(lon: number) {
    return ((lon + 180) / 360) * 92 - 46;
}

export function projectLatToZ(lat: number) {
    // Equirectangular is a 2:1 projection (360° lon × 180° lat). With the map
    // plane 92 units wide, the depth must be 46 (92 / 2) so continents keep their
    // true proportions instead of being stretched vertically.
    return ((90 - lat) / 180) * 46 - 23;
}

// Real-world coastline outlines in [lon, lat], anchored so turbine sites land on
// their true continents. Detailed enough to read as a recognizable world map.
const WORLD: number[][][] = [
    // North America (incl. Florida, Gulf of Mexico, Baja, Alaska)
    [[-166, 68], [-157, 71], [-150, 70], [-140, 70], [-125, 70], [-110, 69], [-95, 70], [-85, 73], [-80, 70], [-78, 62], [-64, 60], [-60, 52], [-66, 48], [-70, 45], [-74, 40], [-76, 36], [-81, 31], [-80, 25], [-83, 28], [-90, 30], [-94, 29], [-97, 26], [-97, 22], [-105, 22], [-110, 24], [-114, 28], [-117, 32], [-121, 35], [-124, 40], [-124, 46], [-125, 49], [-130, 54], [-136, 58], [-145, 60], [-152, 59], [-158, 63], [-163, 66]],
    // Greenland
    [[-46, 60], [-50, 64], [-54, 68], [-58, 72], [-55, 76], [-48, 79], [-38, 82], [-25, 82], [-18, 78], [-20, 73], [-26, 69], [-33, 66], [-40, 63]],
    // South America (Brazil bulge, Cape Horn)
    [[-78, 8], [-72, 11], [-62, 10], [-52, 5], [-50, 0], [-44, -2], [-38, -5], [-35, -8], [-39, -14], [-43, -23], [-48, -26], [-54, -33], [-58, -35], [-63, -41], [-66, -45], [-69, -50], [-72, -53], [-74, -50], [-71, -44], [-72, -38], [-71, -30], [-70, -23], [-70, -18], [-74, -15], [-77, -12], [-79, -6], [-81, -4], [-80, 1], [-78, 5]],
    // Africa (Gulf of Guinea, Horn of Africa, Med + Red Sea coasts)
    [[-16, 21], [-13, 28], [-9, 32], [-6, 35], [-1, 36], [5, 36], [12, 33], [18, 31], [24, 32], [30, 31], [33, 30], [34, 26], [35, 22], [37, 18], [40, 15], [42, 12], [44, 11], [48, 11], [51, 9], [51, 6], [49, 2], [45, -1], [43, -5], [41, -11], [39, -16], [35, -21], [33, -25], [32, -29], [28, -33], [24, -34], [20, -34], [18, -29], [16, -23], [15, -18], [13, -12], [12, -6], [9, -2], [9, 2], [8, 4], [4, 6], [-2, 5], [-8, 5], [-14, 9], [-17, 15]],
    // Madagascar
    [[44, -16], [47, -15], [50, -20], [48, -25], [45, -24], [43, -19]],
    // Europe (Iberia, France, Italy, Scandinavia, Baltic)
    [[-10, 37], [-9, 41], [-9, 44], [-4, 44], [-1, 46], [-4, 48], [-1, 49], [2, 51], [4, 52], [7, 53], [7, 55], [10, 58], [6, 58], [5, 60], [8, 62], [11, 64], [15, 67], [20, 69], [26, 71], [28, 69], [26, 65], [30, 62], [30, 57], [27, 57], [23, 56], [20, 55], [16, 54], [13, 54], [12, 50], [14, 46], [18, 46], [19, 42], [16, 40], [14, 42], [12, 45], [8, 44], [4, 43], [2, 42], [-3, 43]],
    // Great Britain
    [[-5, 50], [-4, 53], [-5, 55], [-3, 57], [-2, 58], [0, 58], [1, 53], [1, 52], [-2, 50]],
    // Ireland
    [[-10, 52], [-10, 54], [-7, 55], [-6, 53], [-7, 51]],
    // Asia (Arabia, India peninsula, SE Asia, China, Korea, Kamchatka, Siberia)
    [[30, 57], [40, 55], [50, 52], [55, 48], [52, 45], [50, 42], [48, 41], [45, 40], [44, 37], [40, 37], [36, 36], [36, 31], [34, 28], [38, 25], [44, 24], [50, 27], [56, 25], [60, 24], [63, 25], [66, 25], [68, 23], [70, 21], [72, 17], [74, 13], [77, 8], [79, 10], [80, 15], [83, 18], [87, 21], [89, 22], [91, 21], [94, 18], [97, 16], [99, 10], [103, 6], [105, 9], [105, 14], [108, 18], [110, 21], [113, 22], [117, 23], [120, 26], [122, 30], [121, 34], [123, 37], [126, 39], [127, 42], [130, 43], [131, 45], [135, 44], [138, 46], [140, 46], [143, 49], [142, 52], [145, 54], [150, 57], [154, 59], [159, 62], [164, 66], [170, 66], [177, 68], [180, 70], [172, 72], [160, 71], [148, 73], [135, 73], [120, 74], [105, 76], [90, 76], [78, 74], [70, 73], [62, 71], [55, 70], [48, 68], [40, 66], [34, 62], [31, 59]],
    // Japan
    [[132, 33], [136, 35], [139, 37], [141, 40], [142, 42], [140, 42], [137, 36], [134, 33]],
    // Australia
    [[114, -22], [114, -27], [116, -31], [119, -34], [124, -33], [129, -32], [131, -31], [134, -33], [138, -35], [141, -38], [144, -38], [147, -38], [150, -37], [153, -31], [153, -28], [152, -25], [149, -21], [146, -19], [143, -14], [141, -17], [137, -12], [135, -15], [131, -12], [128, -15], [124, -16], [122, -18], [118, -20]],
    // Tasmania
    [[145, -41], [148, -41], [147, -43], [144, -43]],
    // Central America bridge
    [[-98, 22], [-95, 20], [-91, 18], [-88, 19], [-86, 17], [-84, 10], [-78, 8], [-80, 6], [-86, 8], [-90, 11], [-93, 15], [-97, 18]],
    // Caribbean arc
    [[-84, 23], [-81, 24], [-79, 23], [-77, 22], [-75, 21], [-73, 20], [-71, 19], [-69, 18], [-67, 18], [-66, 17], [-68, 16], [-71, 16], [-74, 17], [-77, 18], [-80, 19], [-82, 21]],
    // Arabian Peninsula (separate silhouette for readability)
    [[35, 31], [39, 32], [45, 30], [50, 26], [55, 24], [56, 20], [52, 16], [47, 14], [43, 16], [40, 20], [36, 24]],
    // India peninsula detail
    [[68, 23], [71, 23], [74, 21], [77, 18], [79, 13], [80, 8], [78, 8], [75, 12], [73, 16], [70, 20]],
    // Sumatra
    [[95, 5], [100, 3], [103, 0], [105, -3], [102, -5], [98, -1], [95, 3]],
    // Java
    [[105, -6], [110, -6], [114, -7], [112, -9], [107, -9], [105, -8]],
    // Borneo
    [[109, 3], [114, 5], [118, 4], [119, 0], [116, -3], [111, -3], [109, 1]],
    // Philippines
    [[120, 18], [122, 16], [123, 14], [124, 12], [123, 10], [121, 9], [120, 11], [119, 14]],
    // New Guinea
    [[131, -2], [137, -3], [143, -4], [149, -7], [145, -9], [138, -8], [133, -6]],
    // New Zealand
    [[173, -35], [176, -37], [178, -41], [174, -43], [169, -46], [166, -45], [169, -41], [171, -38]],
];

// Tapered, slightly twisted turbine blade (length along +Y).
export function createBladeGeometry() {
    const shape = new THREE.Shape();
    shape.moveTo(0.16, 0);
    shape.lineTo(0.22, 0.3);
    shape.lineTo(0.15, 1.2);
    shape.lineTo(0.09, 2.0);
    shape.lineTo(0.04, 2.5);
    shape.lineTo(0.0, 2.6);
    shape.lineTo(-0.05, 2.5);
    shape.lineTo(-0.1, 2.0);
    shape.lineTo(-0.16, 1.2);
    shape.lineTo(-0.2, 0.3);
    shape.lineTo(-0.14, 0);
    shape.closePath();
    const geo = new THREE.ExtrudeGeometry(shape, {
        depth: 0.06,
        bevelEnabled: true,
        bevelThickness: 0.02,
        bevelSize: 0.02,
        bevelSegments: 2,
        steps: 1,
    });
    geo.translate(0, 0, -0.04);
    return geo;
}

type SignalKey = "power" | "wind" | "temp" | "vibration";

interface SignalMetadata {
    key: SignalKey;
    label: string;
    ontologyProperty: string;
    unit: string;
    warn: number;
    alarm: number;
    governsHealth: boolean;
    get: (t: TurbineTelemetry) => number;
}

// Single source of truth for signal bands, mirrored from the WindTurbine ontology
// Sensor metadata (Unit, MinThreshold/MaxThreshold) and the Data Agent threshold
// guidance (e.g. vibration: normal <4, warning 4–6, high 6–8, critical >8 mm/s).
// Health is governed only by condition signals (temp, vibration); power/wind are
// informational context, so they never drive a turbine's alarm status.
const SIGNAL_METADATA: Record<SignalKey, SignalMetadata> = {
    power: { key: "power", label: "Power", ontologyProperty: "PowerOutputKW", unit: "kW", warn: Infinity, alarm: Infinity, governsHealth: false, get: (t) => t.powerKw },
    wind: { key: "wind", label: "Wind", ontologyProperty: "WindSpeedMs", unit: "m/s", warn: 16, alarm: 22, governsHealth: false, get: (t) => t.windMs },
    temp: { key: "temp", label: "Nacelle", ontologyProperty: "GeneratorTempC", unit: "\u00b0C", warn: 67, alarm: 79, governsHealth: true, get: (t) => t.nacelleTempC },
    vibration: { key: "vibration", label: "Vibration", ontologyProperty: "VibrationMmS", unit: "mm/s", warn: 4, alarm: 8, governsHealth: true, get: (t) => t.vibrationMmS },
};

const SIGNAL_ORDER: SignalKey[] = ["power", "wind", "temp", "vibration"];
const STATUS_RANK: Record<TurbineStatus, number> = { healthy: 0, warning: 1, alarm: 2 };

// Runtime warn/alarm overrides sourced from the ontology backend (SensorThreshold
// store) at startup. Empty by default so the pure classifiers fall back to the
// static SIGNAL_METADATA bands — keeping default behaviour and unit tests
// deterministic. Applying overrides is fallback-safe: an unreachable backend
// simply leaves the compiled-in defaults in place.
const THRESHOLD_OVERRIDES = new Map<SignalKey, { warn: number; alarm: number }>();

function isSignalKey(key: string): key is SignalKey {
    return key === "power" || key === "wind" || key === "temp" || key === "vibration";
}

// Resolve the active band for a signal: ontology override when present, else the
// compiled-in default.
function activeBands(key: SignalKey): { warn: number; alarm: number } {
    return THRESHOLD_OVERRIDES.get(key) ?? SIGNAL_METADATA[key];
}

// Adopt ontology-published threshold bands as runtime overrides. Only rows with a
// known signalKey and a coherent band (non-negative, warn <= alarm; Infinity
// allowed for informational signals) are accepted; malformed rows are ignored so
// a bad backend row can never destabilise classification. Returns the count applied.
export function applyThresholdOverrides(rows: SignalThresholdRecord[]): number {
    let applied = 0;
    for (const row of rows) {
        if (!isSignalKey(row.signalKey)) continue;
        if (!(row.warn >= 0) || !(row.alarm >= 0) || row.warn > row.alarm) continue;
        THRESHOLD_OVERRIDES.set(row.signalKey, { warn: row.warn, alarm: row.alarm });
        applied += 1;
    }
    return applied;
}

// Drop every runtime override, restoring the compiled-in default bands.
export function clearThresholdOverrides(): void {
    THRESHOLD_OVERRIDES.clear();
}

// Classify a single signal reading against its active threshold band.
export function signalState(key: SignalKey, value: number): TurbineStatus {
    const m = activeBands(key);
    if (value >= m.alarm) return "alarm";
    if (value >= m.warn) return "warning";
    return "healthy";
}

export function signalColor(key: SignalKey, value: number): string {
    return STATUS_COLORS[signalState(key, value)];
}

// Overall turbine status = worst band across the health-governing signals only.
export function deriveTurbineStatus(nacelleTempC: number, vibrationMmS: number): TurbineStatus {
    let worst: TurbineStatus = "healthy";
    for (const key of SIGNAL_ORDER) {
        if (!SIGNAL_METADATA[key].governsHealth) {
            continue;
        }
        const value = key === "temp" ? nacelleTempC : vibrationMmS;
        const s = signalState(key, value);
        if (STATUS_RANK[s] > STATUS_RANK[worst]) {
            worst = s;
        }
    }
    return worst;
}

// Flatten the signal metadata into ontology-store rows (the single source the app
// publishes to the Fabric backend and renders in the thresholds reference card).
export function thresholdRows(): SignalThresholdRecord[] {
    return SIGNAL_ORDER.map((key) => {
        const m = SIGNAL_METADATA[key];
        const bands = activeBands(key);
        return {
            signalKey: m.key,
            ontologyProperty: m.ontologyProperty,
            unit: m.unit,
            warn: bands.warn,
            alarm: bands.alarm,
            governsHealth: m.governsHealth,
        };
    });
}

// Human-readable band summary for a threshold row (informational when unbanded).
export function formatBand(row: { warn: number; alarm: number; unit: string }): string {
    if (!Number.isFinite(row.alarm)) {
        return "informational";
    }
    return `warn \u2265 ${row.warn}${row.unit} \u00b7 alarm \u2265 ${row.alarm}${row.unit}`;
}

export interface SiteSummary {
    id: string;
    name: string;
    turbineCount: number;
    totalKw: number;
    ratedMw: number;
    capacityFactor: number;
    alarms: number;
    warnings: number;
    healthy: number;
    avgWindMs: number;
    avgNacelleTempC: number;
    avgVibrationMmS: number;
}

// Pure per-site aggregation for the site drill-down view: rolls each site's
// turbines into scoped KPIs (output, capacity factor, health counts, averages).
// Sites with no turbines report zeros so the UI can render them safely.
export function summarizeSites(
    turbines: { siteId: string; status: TurbineStatus; powerKw: number; windMs: number; nacelleTempC: number; vibrationMmS: number }[],
    sites: { id: string; name: string; capacityMw: number }[],
): SiteSummary[] {
    return sites.map((site) => {
        const local = turbines.filter((t) => t.siteId === site.id);
        const n = local.length;
        const totalKw = local.reduce((sum, t) => sum + t.powerKw, 0);
        const alarms = local.filter((t) => t.status === "alarm").length;
        const warnings = local.filter((t) => t.status === "warning").length;
        const ratedMw = site.capacityMw * n;
        const avg = (sel: (t: (typeof local)[number]) => number) => (n > 0 ? local.reduce((sum, t) => sum + sel(t), 0) / n : 0);
        return {
            id: site.id,
            name: site.name,
            turbineCount: n,
            totalKw,
            ratedMw,
            capacityFactor: ratedMw > 0 ? (totalKw / 1000 / ratedMw) * 100 : 0,
            alarms,
            warnings,
            healthy: n - alarms - warnings,
            avgWindMs: +avg((t) => t.windMs).toFixed(1),
            avgNacelleTempC: +avg((t) => t.nacelleTempC).toFixed(1),
            avgVibrationMmS: +avg((t) => t.vibrationMmS).toFixed(1),
        };
    });
}

// Anchor points (in twin-scene world space) for the part value callouts.
export const TWIN_PARTS: { key: string; caption: string; pos: [number, number, number] }[] = [
    { key: "rotor", caption: "Rotor", pos: [2.7, 12.6, 0] },
    { key: "nacelle", caption: "Nacelle", pos: [-2.0, 11.1, 0] },
    { key: "drivetrain", caption: "Drivetrain", pos: [1.6, 7.4, 0] },
    { key: "base", caption: "Output", pos: [1.4, 0.9, 0] },
];

export const TWIN_COMPONENT_DEVICES: Record<TwinPartKey, TwinDeviceNode[]> = {
    rotor: [
        {
            key: "rotor.pitch-control",
            component: "rotor",
            label: "Pitch control",
            property: "BladePitchDeg",
            unit: "°",
            note: "Controls blade angle to capture wind efficiently and cap loads.",
            anchor: [4.4, 13.6, -0.4],
            lookAt: [4.4, 13.6, -0.4],
            offset: [6.5, 1.6, 4.4],
            zoom: 0.52,
            value: (t) => `${Math.min(90, Math.round(t.windMs * 2.8))}`,
            status: (t) => signalState("wind", t.windMs),
        },
        {
            key: "rotor.hub-bearing",
            component: "rotor",
            label: "Hub bearing",
            property: "HubBearingTempC",
            unit: "°C",
            note: "Mechanical bearing load under the rotor hub.",
            anchor: [1.9, 12.9, 0.7],
            lookAt: [1.9, 12.9, 0.7],
            offset: [6.0, 1.8, 5.3],
            zoom: 0.58,
            value: (t) => `${(t.nacelleTempC + 2.5).toFixed(1)}`,
            status: (t) => signalState("temp", t.nacelleTempC),
        },
    ],
    nacelle: [
        {
            key: "nacelle.generator",
            component: "nacelle",
            label: "Generator",
            property: "GeneratorTempC",
            unit: "°C",
            note: "Thermal state of the generator windings and cooling path.",
            anchor: [-0.2, 11.8, 0.6],
            lookAt: [-0.2, 11.8, 0.6],
            offset: [5.0, 1.8, 5.7],
            zoom: 0.6,
            value: (t) => `${t.nacelleTempC.toFixed(1)}`,
            status: (t) => signalState("temp", t.nacelleTempC),
        },
        {
            key: "nacelle.converter",
            component: "nacelle",
            label: "Power converter",
            property: "ConverterLoadPct",
            unit: "%",
            note: "Electrical conversion and grid interface subsystem.",
            anchor: [-2.6, 10.7, -0.3],
            lookAt: [-2.6, 10.7, -0.3],
            offset: [4.7, 2.1, 6.0],
            zoom: 0.63,
            value: (t) => `${Math.min(100, Math.round((t.powerKw / 5200) * 100))}`,
            status: (t) => signalState("power", t.powerKw),
        },
    ],
    drivetrain: [
        {
            key: "drivetrain.gearbox",
            component: "drivetrain",
            label: "Gearbox",
            property: "GearboxVibrationMmS",
            unit: "mm/s",
            note: "Mechanical transmission between rotor and generator.",
            anchor: [2.0, 8.3, 0.1],
            lookAt: [2.0, 8.3, 0.1],
            offset: [6.1, 1.7, 6.5],
            zoom: 0.7,
            value: (t) => `${(t.vibrationMmS * 1.15).toFixed(1)}`,
            status: (t) => signalState("vibration", t.vibrationMmS),
        },
        {
            key: "drivetrain.main-shaft",
            component: "drivetrain",
            label: "Main shaft",
            property: "ShaftLoadPct",
            unit: "%",
            note: "Transfers rotor torque into the drivetrain chain.",
            anchor: [1.0, 6.9, -0.2],
            lookAt: [1.0, 6.9, -0.2],
            offset: [6.4, 1.4, 6.8],
            zoom: 0.74,
            value: (t) => `${Math.min(100, Math.round((t.windMs / 25) * 100))}`,
            status: (t) => signalState("wind", t.windMs),
        },
    ],
    base: [
        {
            key: "base.transformer",
            component: "base",
            label: "Transformer",
            property: "TransformerTempC",
            unit: "°C",
            note: "Output conditioning and grid-step-up hardware.",
            anchor: [2.7, 1.5, 0.4],
            lookAt: [2.7, 1.5, 0.4],
            offset: [6.9, 2.1, 7.2],
            zoom: 0.82,
            value: (t) => `${(t.nacelleTempC + 7).toFixed(1)}`,
            status: (t) => signalState("temp", t.nacelleTempC),
        },
        {
            key: "base.control-cabinet",
            component: "base",
            label: "Control cabinet",
            property: "ControllerHealthPct",
            unit: "%",
            note: "Supervisory control, telemetry and alarms.",
            anchor: [0.5, 0.8, -0.6],
            lookAt: [0.5, 0.8, -0.6],
            offset: [7.3, 2.5, 7.8],
            zoom: 0.86,
            value: (t) => `${Math.max(0, 100 - Math.round(t.vibrationMmS * 4))}`,
            status: (t) => signalState("vibration", t.vibrationMmS),
        },
    ],
};

export function twinDeviceSeeds(graph: Record<TwinPartKey, TwinDeviceNode[]>): TurbineDeviceRecord[] {
    let order = 0;
    return (Object.keys(graph) as TwinPartKey[]).flatMap((component) =>
        graph[component].map((d) => ({
            deviceKey: d.key,
            component: d.component,
            label: d.label,
            property: d.property,
            unit: d.unit,
            note: d.note,
            anchorX: d.anchor[0],
            anchorY: d.anchor[1],
            anchorZ: d.anchor[2],
            lookAtX: d.lookAt[0],
            lookAtY: d.lookAt[1],
            lookAtZ: d.lookAt[2],
            offsetX: d.offset[0],
            offsetY: d.offset[1],
            offsetZ: d.offset[2],
            zoom: d.zoom,
            sortOrder: order++,
        }))
    );
}

export function mergeTwinDeviceGraph(
    rows: TurbineDeviceRecord[],
    fallback: Record<TwinPartKey, TwinDeviceNode[]>,
): Record<TwinPartKey, TwinDeviceNode[]> {
    const fallbackByKey = new Map<TwinDeviceKey, TwinDeviceNode>(
        (Object.keys(fallback) as TwinPartKey[]).flatMap((component) =>
            fallback[component].map((d) => [d.key, d] as const)
        ),
    );

    const next: Record<TwinPartKey, TwinDeviceNode[]> = {
        rotor: [],
        nacelle: [],
        drivetrain: [],
        base: [],
    };

    rows
        .slice()
        .sort((a, b) => a.sortOrder - b.sortOrder)
        .forEach((r) => {
            const component = r.component as TwinPartKey;
            if (!(component in next)) {
                return;
            }
            const key = r.deviceKey as TwinDeviceKey;
            const fallbackNode = fallbackByKey.get(key);
            if (!fallbackNode) {
                return;
            }
            next[component].push({
                ...fallbackNode,
                key,
                component,
                label: r.label,
                property: r.property,
                unit: r.unit,
                note: r.note,
                anchor: [r.anchorX, r.anchorY, r.anchorZ],
                lookAt: [r.lookAtX, r.lookAtY, r.lookAtZ],
                offset: [r.offsetX, r.offsetY, r.offsetZ],
                zoom: r.zoom,
            });
        });

    (Object.keys(next) as TwinPartKey[]).forEach((component) => {
        if (next[component].length === 0) {
            next[component] = fallback[component];
        }
    });

    return next;
}

export function formatVec(v: [number, number, number]): string {
    return v.map((n) => Number(n.toFixed(3))).join(", ");
}

function parseVec(input: string, fallback: [number, number, number]): [number, number, number] {
    const parts = input
        .split(",")
        .map((s) => Number(s.trim()))
        .filter((n) => Number.isFinite(n));
    if (parts.length !== 3) {
        return fallback;
    }
    return [parts[0], parts[1], parts[2]];
}

function draftFromDevice(device: TwinDeviceNode, sortOrder: number): TwinDeviceDraft {
    return {
        label: device.label,
        property: device.property,
        unit: device.unit,
        note: device.note,
        zoom: String(device.zoom),
        sortOrder: String(sortOrder),
        anchor: formatVec(device.anchor),
        lookAt: formatVec(device.lookAt),
        offset: formatVec(device.offset),
    };
}

export function normalizeDraft(
    draft: TwinDeviceDraft,
    base: { zoom: number; sortOrder: number; anchor: [number, number, number]; lookAt: [number, number, number]; offset: [number, number, number] },
): {
    label: string;
    property: string;
    unit: string;
    note: string;
    zoom: number;
    sortOrder: number;
    anchor: [number, number, number];
    lookAt: [number, number, number];
    offset: [number, number, number];
} {
    const zoom = Number(draft.zoom);
    const sortOrder = Number(draft.sortOrder);
    return {
        label: draft.label.trim() || "Device",
        property: draft.property.trim() || "Property",
        unit: draft.unit.trim() || "",
        note: draft.note.trim() || "No note provided.",
        zoom: Number.isFinite(zoom) ? Math.max(0.16, Math.min(2, zoom)) : base.zoom,
        sortOrder: Number.isFinite(sortOrder) ? Math.max(0, Math.round(sortOrder)) : base.sortOrder,
        anchor: parseVec(draft.anchor, base.anchor),
        lookAt: parseVec(draft.lookAt, base.lookAt),
        offset: parseVec(draft.offset, base.offset),
    };
}

export function getTwinDeviceLabel(part: TwinPartKey, deviceKey: TwinDeviceKey): string {
    return TWIN_COMPONENT_DEVICES[part].find((d) => d.key === deviceKey)?.label ?? deviceKey;
}

export function createMapTexture(sites: WindSite[]) {
    const canvas = document.createElement("canvas");
    canvas.width = 2048;
    canvas.height = 1024;
    const ctx = canvas.getContext("2d");
    if (!ctx) {
        return new THREE.CanvasTexture(canvas);
    }

    const w = canvas.width;
    const h = canvas.height;
    const toPx = (lon: number, lat: number): [number, number] => [((lon + 180) / 360) * w, ((90 - lat) / 180) * h];

    // Transparent overlay: the lit ocean plane shows through; we only paint land.
    ctx.strokeStyle = "rgba(150, 205, 255, 0.10)";
    ctx.lineWidth = 1;
    for (let lon = -180; lon <= 180; lon += 15) {
        const x = ((lon + 180) / 360) * w;
        ctx.beginPath();
        ctx.moveTo(x, 0);
        ctx.lineTo(x, h);
        ctx.stroke();
    }
    for (let lat = -75; lat <= 75; lat += 15) {
        const y = ((90 - lat) / 180) * h;
        ctx.beginPath();
        ctx.moveTo(0, y);
        ctx.lineTo(w, y);
        ctx.stroke();
    }

    const tracePoly = (poly: number[][]) => {
        ctx.beginPath();
        const [sx, sy] = toPx(poly[0][0], poly[0][1]);
        ctx.moveTo(sx, sy);
        for (let i = 1; i < poly.length; i += 1) {
            const [px, py] = toPx(poly[i][0], poly[i][1]);
            ctx.lineTo(px, py);
        }
        ctx.closePath();
    };

    ctx.lineJoin = "round";

    // Pass 1 - shallow-water coastal halo.
    ctx.save();
    ctx.shadowColor = "rgba(120, 235, 205, 0.85)";
    ctx.shadowBlur = 20;
    ctx.fillStyle = "rgba(92, 84, 68, 1)";
    WORLD.forEach((poly) => {
        tracePoly(poly);
        ctx.fill();
    });
    ctx.restore();

    // Pass 2 - crisp land with subtle relief gradient + coastline stroke.
    const landGrad = ctx.createLinearGradient(0, 0, 0, h);
    landGrad.addColorStop(0, "#8f886f");
    landGrad.addColorStop(0.5, "#7a735e");
    landGrad.addColorStop(1, "#655f4f");
    WORLD.forEach((poly) => {
        tracePoly(poly);
        ctx.fillStyle = landGrad;
        ctx.fill();
        ctx.strokeStyle = "rgba(233, 219, 185, 0.82)";
        ctx.lineWidth = 2.5;
        ctx.stroke();
    });

    sites.forEach((site, idx) => {
        const x = ((site.lon + 180) / 360) * w;
        const y = ((90 - site.lat) / 180) * h;
        const color = SITE_COLORS[idx % SITE_COLORS.length];

        ctx.fillStyle = color;
        ctx.beginPath();
        ctx.arc(x, y, 10, 0, Math.PI * 2);
        ctx.fill();

        ctx.strokeStyle = color;
        ctx.globalAlpha = 0.75;
        ctx.beginPath();
        ctx.arc(x, y, 24, 0, Math.PI * 2);
        ctx.stroke();
        ctx.globalAlpha = 1;

        ctx.fillStyle = "#f2e6cd";
        ctx.font = "20px sans-serif";
        ctx.fillText(site.country, x + 14, y - 12);
    });

    const texture = new THREE.CanvasTexture(canvas);
    texture.anisotropy = 4;
    texture.colorSpace = THREE.SRGBColorSpace;
    texture.needsUpdate = true;
    return texture;
}

// Vertical sky gradient backdrop with selectable day/night cinematic palettes.
export function createSkyTexture(mode: "day" | "night" = "day") {
    const canvas = document.createElement("canvas");
    canvas.width = 32;
    canvas.height = 512;
    const ctx = canvas.getContext("2d");
    if (!ctx) {
        return new THREE.CanvasTexture(canvas);
    }

    const grad = ctx.createLinearGradient(0, 0, 0, canvas.height);
    if (mode === "night") {
        grad.addColorStop(0, "#07080b");
        grad.addColorStop(0.38, "#101217");
        grad.addColorStop(0.72, "#1a1d25");
        grad.addColorStop(1, "#2a2c36");
    } else {
        grad.addColorStop(0, "#0b0c0f");
        grad.addColorStop(0.42, "#17181c");
        grad.addColorStop(0.74, "#2a2520");
        grad.addColorStop(1, "#4c3c28");
    }
    ctx.fillStyle = grad;
    ctx.fillRect(0, 0, canvas.width, canvas.height);

    for (let i = 0; i < 70; i += 1) {
        const x = seededRand(i * 2 + 1) * canvas.width;
        const y = seededRand(i * 2 + 2) * canvas.height * 0.45;
        ctx.globalAlpha = 0.18 + seededRand(i + 5) * 0.5;
        ctx.fillStyle = mode === "night" ? "#cfd5e2" : "#eadbc2";
        ctx.fillRect(x, y, 1, 1);
    }
    ctx.globalAlpha = 1;

    const texture = new THREE.CanvasTexture(canvas);
    texture.colorSpace = THREE.SRGBColorSpace;
    texture.needsUpdate = true;
    return texture;
}

// Lit-ocean texture: graphite depth + soft warm glint + drifting ripple bands.
export function createOceanTexture() {
    const canvas = document.createElement("canvas");
    canvas.width = 1024;
    canvas.height = 1024;
    const ctx = canvas.getContext("2d");
    if (!ctx) {
        return new THREE.CanvasTexture(canvas);
    }

    const w = canvas.width;
    const h = canvas.height;

    const base = ctx.createLinearGradient(0, 0, 0, h);
    base.addColorStop(0, "#272c33");
    base.addColorStop(0.5, "#1f242b");
    base.addColorStop(1, "#171b21");
    ctx.fillStyle = base;
    ctx.fillRect(0, 0, w, h);

    const glint = ctx.createRadialGradient(w * 0.64, h * 0.34, 24, w * 0.64, h * 0.34, w * 0.6);
    glint.addColorStop(0, "rgba(224, 186, 116, 0.15)");
    glint.addColorStop(0.45, "rgba(190, 152, 90, 0.07)");
    glint.addColorStop(1, "rgba(186, 148, 84, 0)");
    ctx.fillStyle = glint;
    ctx.fillRect(0, 0, w, h);

    ctx.strokeStyle = "rgba(200, 176, 134, 0.035)";
    ctx.lineWidth = 2;
    for (let i = 0; i < 110; i += 1) {
        const y = seededRand(i + 1) * h;
        const amp = 5 + seededRand(i + 2) * 12;
        ctx.beginPath();
        for (let x = 0; x <= w; x += 32) {
            const yy = y + Math.sin((x / w) * Math.PI * 6 + i) * amp;
            if (x === 0) {
                ctx.moveTo(x, yy);
            } else {
                ctx.lineTo(x, yy);
            }
        }
        ctx.stroke();
    }

    const texture = new THREE.CanvasTexture(canvas);
    texture.wrapS = THREE.RepeatWrapping;
    texture.wrapT = THREE.RepeatWrapping;
    texture.repeat.set(2, 1.4);
    texture.anisotropy = 4;
    texture.colorSpace = THREE.SRGBColorSpace;
    texture.needsUpdate = true;
    return texture;
}

function buildFarm(seedOffset: number): TurbineTelemetry[] {
    const rows: TurbineTelemetry[] = [];

    SITES.forEach((site, siteIdx) => {
        const cx = projectLonToX(site.lon);
        const cz = projectLatToZ(site.lat);

        for (let i = 0; i < site.turbineCount; i += 1) {
            const idx = siteIdx * 100 + i;
            const angle = (Math.PI * 2 * i) / Math.max(site.turbineCount, 1);
            const radius = 0.9 + (i % 3) * 0.6;
            const x = cx + Math.cos(angle) * radius;
            const z = cz + Math.sin(angle) * radius;

            const id = `${site.id}-WT-${String(i + 1).padStart(2, "0")}`;
            const windMs = 5 + seededRand(idx + 3 + seedOffset) * 13;
            const baseKw = site.capacityMw * 220;
            const powerKw = Math.round(baseKw + windMs * 140 + seededRand(idx + 7 + seedOffset) * 250);
            const nacelleTempC = 44 + seededRand(idx + 11 + seedOffset) * 44;
            const vibrationMmS = +(1.2 + seededRand(idx + 15 + seedOffset) * 7.3).toFixed(1);

            const status: TurbineStatus = deriveTurbineStatus(nacelleTempC, vibrationMmS);

            rows.push({
                id,
                siteId: site.id,
                siteName: site.name,
                latitude: site.lat + Math.sin(angle) * 0.18,
                longitude: site.lon + Math.cos(angle) * 0.22,
                x,
                z,
                powerKw,
                windMs: +windMs.toFixed(1),
                nacelleTempC: +nacelleTempC.toFixed(1),
                vibrationMmS,
                status,
            });
        }
    });

    return rows;
}

// Live refresh cadence for the real semantic-model feed (kept close to the
// synthetic seed cadence so the two paths feel consistent to the operator).
const LIVE_TELEMETRY_REFRESH_MS = 5000;

// Assemble live semantic-model rows into the same TurbineTelemetry shape the
// scene renders, reusing the ontology farm coordinates and the shared status
// bands so real data flows through the identical rendering path as buildFarm().
function assembleLiveView(snapshot: LiveTelemetrySnapshot): { turbines: TurbineTelemetry[]; sites: WindSite[] } {
    const metricsById = new Map(snapshot.metrics.map((m) => [m.turbineId, m]));
    const farmById = new Map(snapshot.farms.map((f) => [f.farmId, f]));
    const turbinesByFarm = new Map<string, string[]>();
    for (const t of snapshot.turbines) {
        const list = turbinesByFarm.get(t.farmId) ?? [];
        list.push(t.turbineId);
        turbinesByFarm.set(t.farmId, list);
    }

    const turbines: TurbineTelemetry[] = [];
    for (const farm of snapshot.farms) {
        const ids = turbinesByFarm.get(farm.farmId) ?? [];
        const cx = projectLonToX(farm.longitude);
        const cz = projectLatToZ(farm.latitude);
        ids.forEach((turbineId, i) => {
            const angle = (Math.PI * 2 * i) / Math.max(ids.length, 1);
            const radius = 0.9 + (i % 3) * 0.6;
            const m = metricsById.get(turbineId);
            const nacelleTempC = +(m?.nacelleTempC ?? 0).toFixed(1);
            const vibrationMmS = +(m?.vibrationMmS ?? 0).toFixed(1);
            turbines.push({
                id: turbineId,
                siteId: farm.farmId,
                siteName: farm.farmName,
                latitude: farm.latitude + Math.sin(angle) * 0.18,
                longitude: farm.longitude + Math.cos(angle) * 0.22,
                x: cx + Math.cos(angle) * radius,
                z: cz + Math.sin(angle) * radius,
                powerKw: Math.round(m?.powerKw ?? 0),
                windMs: +(m?.windMs ?? 0).toFixed(1),
                nacelleTempC,
                vibrationMmS,
                status: deriveTurbineStatus(nacelleTempC, vibrationMmS),
            });
        });
    }

    const sites: WindSite[] = snapshot.farms.map((farm) => ({
        id: farm.farmId,
        name: farm.farmName,
        country: "",
        lat: farm.latitude,
        lon: farm.longitude,
        turbineCount: (turbinesByFarm.get(farm.farmId) ?? []).length,
        capacityMw: farm.capacityMw,
    }));

    // Ignore farms with no coordinates so they cannot collapse turbines to origin.
    return {
        turbines: turbines.filter((t) => farmById.has(t.siteId)),
        sites,
    };
}

// React hook: when a live semantic-model connection is configured, poll it and
// return real turbines + sites; otherwise return null so callers fall back to
// the synthetic feed. Any query failure also yields null (fail-safe).
function useLiveTelemetry(): { turbines: TurbineTelemetry[]; sites: WindSite[] } | null {
    const [snapshot, setSnapshot] = useState<{ turbines: TurbineTelemetry[]; sites: WindSite[] } | null>(null);

    useEffect(() => {
        if (!isLiveTelemetryConfigured()) {
            return;
        }
        let cancelled = false;
        const load = async () => {
            const data = await fetchLiveTelemetry();
            if (cancelled || !data || data.turbines.length === 0) {
                return;
            }
            const view = assembleLiveView(data);
            if (!cancelled && view.turbines.length > 0) {
                setSnapshot(view);
            }
        };
        void load();
        const id = window.setInterval(load, LIVE_TELEMETRY_REFRESH_MS);
        return () => {
            cancelled = true;
            window.clearInterval(id);
        };
    }, []);

    return snapshot;
}

const fabricIqUrl = () => import.meta.env.VITE_FABRIC_IQ_URL?.trim();
const workIqUrl = () => import.meta.env.VITE_WORK_IQ_URL?.trim();

export async function askFabricIQ(question: string, context: Record<string, unknown>, options: { localOnly?: boolean; source?: AskSource } = {}): Promise<AskResult> {
    const telemetry = (context.telemetry as TurbineTelemetry[] | undefined) ?? [];
    const intent = classifyAskIntent(question);
    let remoteFailure: "fabric-iq-unavailable" | "data-agent-failed" | undefined;

    if (options.source && options.source !== "auto") {
        const label = options.source === "work-iq" ? "Work IQ" : "Fabric IQ";
        if (options.localOnly) {
            throw new Error(`${label} is unavailable in local demo mode.`);
        }
        const url = options.source === "work-iq" ? workIqUrl() : fabricIqUrl();
        if (!url) {
            throw new Error(`${label} gateway is not configured.`);
        }
        const result = await queryFabricIq(url, question, label);
        return {
            source: options.source === "work-iq" ? "work-iq" : "powerbi-iq",
            summary: result.answer,
            evidence: result.evidence,
            generatedAt: new Date().toISOString(),
        };
    }

    if (options.localOnly) {
        return {
            source: "local",
            summary: answerQuestion(question, telemetry),
            generatedAt: new Date().toISOString(),
            queryText: "Deterministic local demo engine",
            fallbackReason: "local-demo",
            evidence: [`synthetic telemetry rows: ${telemetry.length}`, "no Fabric or Data Agent request sent"],
        };
    }

    // Fast operational intents are answered deterministically to minimize latency,
    // avoid unnecessary remote calls, and keep triage behavior stable.
    if (intent === "ops-fastpath") {
        return {
            source: "local",
            summary: answerQuestion(question, telemetry),
            generatedAt: new Date().toISOString(),
            queryText: "Deterministic local rule engine",
            fallbackReason: "ops-fastpath",
            evidence: [`telemetry rows: ${telemetry.length}`, "routing: ops-fastpath"],
        };
    }

    const url = fabricIqUrl();
    if (url) {
        try {
            const result = await queryFabricIq(url, question);
            return {
                source: "powerbi-iq",
                summary: result.answer,
                evidence: result.evidence,
                generatedAt: new Date().toISOString(),
            };
        } catch {
            remoteFailure = "fabric-iq-unavailable";
        }
    } else if (isDataAgentConfigured()) {
        try {
            const agentContext = telemetry.length > 24
                ? { ...context, telemetry: telemetry.slice(0, 24) }
                : context;
            const agent = await queryDataAgent(question, agentContext);
            return {
                source: "fabriciq",
                summary: agent.summary,
                generatedAt: new Date().toISOString(),
                queryText: agent.queryText,
                confidence: agent.confidence,
                evidence: agent.evidence,
                transport: agent.transport,
            };
        } catch {
            remoteFailure = "data-agent-failed";
        }
    }

    try {
        const { summary, queryText } = await askOntology(question, context);
        return {
            source: "ontology",
            summary,
            generatedAt: new Date().toISOString(),
            queryText,
            fallbackReason: remoteFailure,
            evidence: ["routing: Rayfin app data"],
        };
    } catch {
        return {
            source: "local",
            summary: `${answerQuestion(question, telemetry)} (offline — Rayfin app backend unreachable)`,
            generatedAt: new Date().toISOString(),
            queryText: "Deterministic local fallback",
            fallbackReason: remoteFailure ?? "rayfin-backend-unreachable",
            evidence: ["Rayfin app backend unreachable", "routing: local fallback"],
        };
    }
}

// Human-readable provenance for an answer's backing engine.
export function sourceLabel(source: AskResult["source"]): string {
    switch (source) {
        case "powerbi-iq":
            return "Fabric IQ · Power BI";
        case "work-iq":
            return "Work IQ · Microsoft 365";
        case "fabriciq":
            return "Fabric Data Agent (live)";
        case "ontology":
            return "Rayfin operational fallback";
        default:
            return "Local engine (offline)";
    }
}

type StatusFilter = TurbineStatus | "all";

function Sparkline({ values, color = "#6ee7ff", forecast }: { values: number[]; color?: string; forecast?: { value: number; lo: number; hi: number } }) {
    if (values.length < 2) {
        return <div className="flex h-8 items-center text-xs text-muted-foreground">Collecting trend…</div>;
    }
    const domain = forecast ? [...values, forecast.value, forecast.lo, forecast.hi] : values;
    const min = Math.min(...domain);
    const max = Math.max(...domain);
    const span = max - min || 1;
    const yOf = (v: number) => 28 - ((v - min) / span) * 26;
    const xMax = forecast ? 78 : 100;
    const points = values
        .map((v, i) => `${(i / (values.length - 1)) * xMax},${yOf(v)}`)
        .join(" ");
    const lastY = yOf(values[values.length - 1]);
    const fx = 100;
    return (
        <svg viewBox="0 0 100 28" preserveAspectRatio="none" className="h-8 w-full">
            {forecast && (
                <>
                    <rect x={xMax} y={Math.min(yOf(forecast.hi), yOf(forecast.lo))} width={fx - xMax} height={Math.max(0.5, Math.abs(yOf(forecast.lo) - yOf(forecast.hi)))} fill={color} opacity={0.16} />
                    <line x1={xMax} y1={lastY} x2={fx} y2={yOf(forecast.value)} stroke={color} strokeWidth={1.2} strokeDasharray="3 2" vectorEffect="non-scaling-stroke" />
                    <circle cx={fx} cy={yOf(forecast.value)} r={1.6} fill={color} />
                </>
            )}
            <polyline points={points} fill="none" stroke={color} strokeWidth={1.5} vectorEffect="non-scaling-stroke" />
        </svg>
    );
}

export function forecastDetail(history: number[], horizon: number): { value: number; lo: number; hi: number; confidence: number } {
    const last = history[history.length - 1] ?? 0;
    const n = history.length;
    if (n < 3) {
        const v = Math.round(last);
        return { value: v, lo: v, hi: v, confidence: 0 };
    }
    const meanX = (n - 1) / 2;
    const meanY = history.reduce((a, b) => a + b, 0) / n;
    let num = 0;
    let den = 0;
    for (let i = 0; i < n; i += 1) {
        num += (i - meanX) * (history[i] - meanY);
        den += (i - meanX) ** 2;
    }
    const slope = den === 0 ? 0 : num / den;
    const intercept = meanY - slope * meanX;
    let ssRes = 0;
    let ssTot = 0;
    for (let i = 0; i < n; i += 1) {
        const pred = intercept + slope * i;
        ssRes += (history[i] - pred) ** 2;
        ssTot += (history[i] - meanY) ** 2;
    }
    const rmse = Math.sqrt(ssRes / n);
    const r2 = ssTot === 0 ? 1 : Math.max(0, 1 - ssRes / ssTot);
    const value = Math.max(0, Math.round(intercept + slope * (n - 1 + horizon)));
    const band = Math.round(rmse * (1 + horizon / 6) * 1.96);
    return { value, lo: Math.max(0, value - band), hi: value + band, confidence: Math.round(r2 * 100) };
}

// Predictive anomaly score (0-1) from nacelle temp and vibration approaching limits.
export function anomalyScore(t: TurbineTelemetry): number {
    const tempScore = (t.nacelleTempC - 60) / 30;
    const vibScore = (t.vibrationMmS - 4) / 4;
    return Math.min(1, Math.max(0, tempScore, vibScore));
}

export interface EscalationForecast {
    direction: "rising" | "stable" | "falling";
    slopePerTick: number;
    etaToAlarmTicks: number | null;
}

// Trend-based escalation forecast over a rolling window of anomaly scores (0..1).
// Fits a least-squares slope; a rising trend projects ticks-to-alarm (score -> 1).
// Fewer than 3 samples is treated as stable so early frames never mislead.
export function forecastEscalation(scores: number[]): EscalationForecast {
    const n = scores.length;
    if (n < 3) {
        return { direction: "stable", slopePerTick: 0, etaToAlarmTicks: null };
    }
    const meanX = (n - 1) / 2;
    const meanY = scores.reduce((a, b) => a + b, 0) / n;
    let num = 0;
    let den = 0;
    for (let i = 0; i < n; i += 1) {
        num += (i - meanX) * (scores[i] - meanY);
        den += (i - meanX) ** 2;
    }
    const slope = den === 0 ? 0 : num / den;
    const current = scores[n - 1];
    const direction = slope > 0.01 ? "rising" : slope < -0.01 ? "falling" : "stable";
    const etaToAlarmTicks = slope > 0.001 && current < 1 ? Math.ceil((1 - current) / slope) : null;
    return { direction, slopePerTick: +slope.toFixed(3), etaToAlarmTicks };
}

export interface ScenarioInput {
    baselineKw: number;
    curtailmentPct: number;
    downtimeTicks: number;
    horizonTicks: number;
}

export interface ScenarioResult {
    projectedKw: number;
    runningTicks: number;
    energyBaselineKwt: number;
    energyScenarioKwt: number;
    energyDeltaKwt: number;
}

// Pure what-if model: apply a curtailment (% output reduction while running) and a
// maintenance downtime (ticks offline) to a baseline output over a horizon, and
// report projected output plus the energy delta (output x ticks) vs doing nothing.
export function simulateScenario(input: ScenarioInput): ScenarioResult {
    const baseline = Math.max(0, input.baselineKw);
    const curtail = Math.min(100, Math.max(0, input.curtailmentPct));
    const horizon = Math.max(0, Math.round(input.horizonTicks));
    const downtime = Math.min(horizon, Math.max(0, Math.round(input.downtimeTicks)));
    const projectedKw = Math.round(baseline * (1 - curtail / 100));
    const runningTicks = horizon - downtime;
    const energyBaselineKwt = baseline * horizon;
    const energyScenarioKwt = projectedKw * runningTicks;
    return {
        projectedKw,
        runningTicks,
        energyBaselineKwt,
        energyScenarioKwt,
        energyDeltaKwt: energyScenarioKwt - energyBaselineKwt,
    };
}

export type WorkOrderPriority = "P1" | "P2" | "P3";
export type WorkOrderComponent = "Gearbox" | "Generator";

type MockWorkIQResponder = {
    id: string;
    name: string;
    role: string;
    skills: WorkOrderComponent[];
    confidenceBySkill: Record<WorkOrderComponent, number>;
    siteCoverage: string[];
    shift: "day" | "swing" | "night";
    onCall: boolean;
    etaMin: number;
    photo: string;
};

type RankedResponder = MockWorkIQResponder & {
    score: number;
    reason: string;
    skillConfidence: number;
    currentLoad: number;
};

type MockWindEvidence = {
    id: string;
    label: string;
    component: WorkOrderComponent;
    image: string;
    capturedAt: string;
};

function svgAvatar(name: string, seed: number, role: string, shift: "day" | "swing" | "night", onCall: boolean): string {
    const profile = role.toLowerCase();
    const isField = /field|maintainer|reliability/.test(profile);
    const isOps = /operations|lead/.test(profile);
    // Semi-realistic 2D portrait: shaded skin, layered hair, detailed eyes,
    // role-based headwear (hard hat / ops headset) and a hi-vis collar.
    const skins = [
        { base: "#f2c9a0", shade: "#d9a877", blush: "#e19a83" },
        { base: "#e2ac7e", shade: "#c2894f", blush: "#d1876a" },
        { base: "#c68a5c", shade: "#a3673c", blush: "#b56a4a" },
        { base: "#8d5a3c", shade: "#6d4026", blush: "#7c4632" },
        { base: "#f7d9bd", shade: "#e0b78d", blush: "#eaa98f" },
    ];
    const skin = skins[seed % skins.length];
    const hair = ["#241812", "#432a19", "#6b4423", "#8a6a3a", "#12100f", "#8a8f98"][seed % 6];
    const eyeColor = ["#5b3a29", "#3b2a1a", "#2e5d5a", "#3f5f86", "#3a3a3a"][seed % 5];
    const jacket = isField ? "#0f766e" : isOps ? "#1d4ed8" : ["#7c3aed", "#9a3412", "#0f172a"][seed % 3];
    const accent = onCall ? "#34d399" : ["#60a5fa", "#f59e0b", "#f472b6", "#a3e635"][seed % 4];
    const bg = shift === "night" ? "#0b1120" : shift === "swing" ? "#14203a" : "#16273f";
    const bg2 = shift === "night" ? "#060a14" : shift === "swing" ? "#0b1424" : "#0d1a2c";
    // Front hairline variants (fringe / side-part / short / center-part / bun-back).
    const hairFront = [
        `<path d='M52 66c-1-22 12-38 28-38s29 15 28 37c-4-10-9-14-15-15-2 8-4 12-9 14-3-8-4-12-7-15-6 3-11 8-16 17-4-4-8-3-9 0Z' fill='url(#hair${seed})'/>`,
        `<path d='M52 64c0-23 13-37 30-37 12 0 22 7 26 19-9-9-19-11-30-8-8 2-19 9-26 26Z' fill='url(#hair${seed})'/>`,
        `<path d='M53 62c1-21 12-34 27-34s26 12 27 33c-5-8-12-12-27-12s-22 4-27 13Z' fill='url(#hair${seed})'/>`,
        `<path d='M52 66c0-23 13-38 28-38s28 15 28 38c-5-9-11-12-14-9-4-6-9-6-14 0-5-6-11-3-14 3-5-3-11-1-14 6Z' fill='url(#hair${seed})'/>`,
        `<path d='M53 60c1-20 12-33 27-33s27 12 28 33c-6-6-13-9-28-9s-21 3-27 9Z' fill='url(#hair${seed})'/><circle cx='80' cy='24' r='8' fill='${hair}'/>`,
    ];
    const helmet = isField
        ? `<path d='M46 50c1-19 15-30 34-30s33 11 34 30c-6-4-14-6-24-7l-2-9c-8-2-16-2-24 0l-1 9c-8 1-13 3-17 7Z' fill='#f6b73c'/><path d='M46 50c1-19 15-30 34-30 5 0 10 1 14 3-20 1-33 12-38 29-5-1-8-2-10-2Z' fill='#ffce6b'/><rect x='42' y='49' width='76' height='7' rx='3.5' fill='#e08a1e'/><rect x='63' y='31' width='34' height='7' rx='3' fill='#e08a1e' opacity='0.9'/>`
        : isOps
        ? `<path d='M50 66c0-18 13-30 30-30s30 12 30 30' fill='none' stroke='#0f172a' stroke-width='6' stroke-linecap='round'/><rect x='44' y='64' width='12' height='20' rx='6' fill='#111827'/><rect x='104' y='64' width='12' height='20' rx='6' fill='#111827'/><path d='M56 92c-6-2-9-8-9-14' stroke='#111827' stroke-width='4' fill='none' stroke-linecap='round'/><circle cx='58' cy='96' r='3.5' fill='#111827'/>`
        : "";
    const svg = `<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 160 160'>
<defs>
    <linearGradient id='bgv${seed}' x1='0' y1='0' x2='0' y2='1'>
        <stop offset='0%' stop-color='${bg}'/>
        <stop offset='100%' stop-color='${bg2}'/>
    </linearGradient>
    <radialGradient id='glow${seed}' cx='0.35' cy='0.28' r='0.7'>
        <stop offset='0%' stop-color='${accent}' stop-opacity='0.28'/>
        <stop offset='100%' stop-color='${accent}' stop-opacity='0'/>
    </radialGradient>
    <linearGradient id='skin${seed}' x1='0.2' y1='0' x2='0.85' y2='1'>
        <stop offset='0%' stop-color='${skin.base}'/>
        <stop offset='100%' stop-color='${skin.shade}'/>
    </linearGradient>
    <linearGradient id='hair${seed}' x1='0' y1='0' x2='0.6' y2='1'>
        <stop offset='0%' stop-color='${hair}'/>
        <stop offset='100%' stop-color='#000000' stop-opacity='0.35'/>
    </linearGradient>
    <radialGradient id='vig${seed}' cx='0.5' cy='0.45' r='0.75'>
        <stop offset='60%' stop-color='#000000' stop-opacity='0'/>
        <stop offset='100%' stop-color='#000000' stop-opacity='0.35'/>
    </radialGradient>
</defs>
<rect width='160' height='160' rx='18' fill='url(#bgv${seed})'/>
<rect width='160' height='160' rx='18' fill='url(#glow${seed})'/>
<!-- shoulders / jacket + hi-vis collar -->
<path d='M34 152c3-24 20-38 46-38s43 14 46 38Z' fill='${jacket}'/>
<path d='M60 120c5 12 35 12 40 0l6 10-8 8H62l-8-8Z' fill='#f5c542'/>
<path d='M64 124c4 9 28 9 32 0l-2 6H66Z' fill='#e2e8f0' opacity='0.55'/>
<!-- neck -->
<path d='M68 108h24v14c0 7-24 7-24 0Z' fill='${skin.shade}'/>
<path d='M68 108h24v6c-6 5-18 5-24 0Z' fill='#000000' opacity='0.18'/>
<!-- back hair -->
<path d='M48 78c0-24 14-42 32-42s32 18 32 42c0 12-3 22-7 30 2-14 1-30-6-38-6 8-32 8-38 0-7 8-8 24-6 38-4-8-7-18-7-30Z' fill='${hair}'/>
<!-- ears -->
<ellipse cx='49' cy='84' rx='7' ry='10' fill='url(#skin${seed})'/><ellipse cx='111' cy='84' rx='7' ry='10' fill='url(#skin${seed})'/>
<path d='M47 80c3 1 4 5 3 9' stroke='${skin.shade}' stroke-width='2' fill='none' stroke-linecap='round'/>
<path d='M113 80c-3 1-4 5-3 9' stroke='${skin.shade}' stroke-width='2' fill='none' stroke-linecap='round'/>
<!-- face -->
<ellipse cx='80' cy='80' rx='31' ry='35' fill='url(#skin${seed})'/>
<path d='M108 74c2 16-6 33-24 38 12 0 24-9 27-23 2-8 0-13-3-15Z' fill='${skin.shade}' opacity='0.5'/>
<ellipse cx='66' cy='92' rx='6' ry='4' fill='${skin.blush}' opacity='0.45'/>
<ellipse cx='94' cy='92' rx='6' ry='4' fill='${skin.blush}' opacity='0.45'/>
<!-- brows -->
<path d='M62 70c5-4 12-4 16-1' stroke='${hair}' stroke-width='3' fill='none' stroke-linecap='round'/>
<path d='M82 69c4-3 11-3 16 1' stroke='${hair}' stroke-width='3' fill='none' stroke-linecap='round'/>
<!-- eyes -->
<ellipse cx='70' cy='79' rx='8.5' ry='5.5' fill='#ffffff'/>
<ellipse cx='90' cy='79' rx='8.5' ry='5.5' fill='#ffffff'/>
<circle cx='71' cy='79' r='3.6' fill='${eyeColor}'/><circle cx='71' cy='79' r='1.7' fill='#111'/><circle cx='72.4' cy='77.6' r='1' fill='#fff'/>
<circle cx='89' cy='79' r='3.6' fill='${eyeColor}'/><circle cx='89' cy='79' r='1.7' fill='#111'/><circle cx='90.4' cy='77.6' r='1' fill='#fff'/>
<path d='M61 76c4-3 12-3 16 0' stroke='${skin.shade}' stroke-width='1.6' fill='none' stroke-linecap='round'/>
<path d='M83 76c4-3 12-3 16 0' stroke='${skin.shade}' stroke-width='1.6' fill='none' stroke-linecap='round'/>
<!-- nose -->
<path d='M80 80c-1 6-3 10-5 12 2 2 6 2 9 0' fill='none' stroke='${skin.shade}' stroke-width='2.4' stroke-linecap='round' stroke-linejoin='round'/>
<!-- mouth -->
<path d='M70 100c6 5 14 5 20 0' stroke='#8a4a3a' stroke-width='3' fill='none' stroke-linecap='round'/>
<path d='M72 101c5 3 11 3 16 0' stroke='${skin.blush}' stroke-width='2' fill='none' stroke-linecap='round' opacity='0.6'/>
${hairFront[seed % hairFront.length]}
${helmet}
<rect width='160' height='160' rx='18' fill='url(#vig${seed})'/>
<circle cx='128' cy='30' r='7' fill='${onCall ? "#34d399" : "rgba(255,255,255,0.22)"}' stroke='#0b1120' stroke-width='2'/>
</svg>`;
    return `data:image/svg+xml;utf8,${encodeURIComponent(svg)}`;
}

function svgMockFieldCapture(label: string, seed: number, component: WorkOrderComponent): string {
    const isGenerator = component === "Generator";
    const isGearbox = component === "Gearbox";
    const subtitle = isGenerator ? "rotor / stator" : isGearbox ? "oil / vibration" : "cabinet / control";
    // Studio-Ghibli-inspired painterly palettes: soft skies, warm light, layered hills.
    const palette = isGenerator
        ? { skyTop: "#ffd9a8", skyBot: "#f7a072", sun: "#fff3d6", hillFar: "#e08a5c", hillMid: "#c96f4a", hillNear: "#8f4a3a", part: "#fbe8c9", partLine: "#7a3b28", cloud: "#fff1e0" }
        : isGearbox
        ? { skyTop: "#cdeef0", skyBot: "#8fd0c9", sun: "#f4ffe9", hillFar: "#8fc99b", hillMid: "#5ea67f", hillNear: "#356b57", part: "#eafaf1", partLine: "#2c5a4a", cloud: "#f4fffb" }
        : { skyTop: "#dcd2f5", skyBot: "#a99ad6", sun: "#fdeeff", hillFar: "#a98fc9", hillMid: "#7d63a6", hillNear: "#4c3a6b", part: "#f1eafc", partLine: "#3d2c5a", cloud: "#f6f0ff" };
    const part = isGenerator
        ? `<g><ellipse cx='150' cy='96' rx='34' ry='16' fill='${palette.partLine}' opacity='0.25'/><rect x='126' y='58' width='50' height='40' rx='12' fill='${palette.part}' stroke='${palette.partLine}' stroke-width='2.5'/><circle cx='151' cy='78' r='13' fill='none' stroke='${palette.partLine}' stroke-width='3'/><path d='M151 67v22M140 78h22M144 71l14 14M158 71l-14 14' stroke='${palette.partLine}' stroke-width='2.4' stroke-linecap='round'/></g>`
        : isGearbox
        ? `<g><ellipse cx='150' cy='98' rx='34' ry='14' fill='${palette.partLine}' opacity='0.25'/><circle cx='150' cy='76' r='22' fill='${palette.part}' stroke='${palette.partLine}' stroke-width='2.5'/><circle cx='150' cy='76' r='7' fill='${palette.partLine}'/><path d='M150 50v10M150 92v10M124 76h10M166 76h10M132 58l7 7M161 87l7 7M132 94l7-7M161 65l7-7' stroke='${palette.partLine}' stroke-width='2.6' stroke-linecap='round'/></g>`
        : `<g><ellipse cx='150' cy='98' rx='34' ry='14' fill='${palette.partLine}' opacity='0.25'/><rect x='128' y='56' width='46' height='44' rx='10' fill='${palette.part}' stroke='${palette.partLine}' stroke-width='2.5'/><path d='M136 66h30M136 76h30M136 86h20' stroke='${palette.partLine}' stroke-width='2.4' stroke-linecap='round'/></g>`;
    const svg = `<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 220 132'>
<defs>
    <linearGradient id='sky${seed}' x1='0' y1='0' x2='0' y2='1'>
        <stop offset='0%' stop-color='${palette.skyTop}'/>
        <stop offset='100%' stop-color='${palette.skyBot}'/>
    </linearGradient>
    <radialGradient id='sun${seed}' cx='0.28' cy='0.32' r='0.5'>
        <stop offset='0%' stop-color='${palette.sun}' stop-opacity='0.95'/>
        <stop offset='100%' stop-color='${palette.sun}' stop-opacity='0'/>
    </radialGradient>
    <clipPath id='card${seed}'><rect width='220' height='132' rx='12'/></clipPath>
</defs>
<g clip-path='url(#card${seed})'>
    <rect width='220' height='132' fill='url(#sky${seed})'/>
    <circle cx='62' cy='42' r='20' fill='${palette.sun}' opacity='0.9'/>
    <rect width='220' height='132' fill='url(#sun${seed})'/>
    <ellipse cx='150' cy='30' rx='26' ry='11' fill='${palette.cloud}' opacity='0.85'/>
    <ellipse cx='172' cy='34' rx='18' ry='9' fill='${palette.cloud}' opacity='0.7'/>
    <ellipse cx='40' cy='58' rx='22' ry='9' fill='${palette.cloud}' opacity='0.6'/>
    <path d='M0 96c40-22 74-16 110 0s70 10 110-8v44H0Z' fill='${palette.hillFar}'/>
    <path d='M0 108c46-16 82-6 120 6s64 6 100-6v24H0Z' fill='${palette.hillMid}'/>
    <path d='M0 120c50-10 92 4 130 8s56-2 90-8v12H0Z' fill='${palette.hillNear}'/>
    ${part}
    <rect x='0' y='108' width='220' height='24' fill='${palette.hillNear}' opacity='0.55'/>
    <text x='12' y='124' font-size='10' fill='#ffffff' opacity='0.95' font-family='Segoe UI, Arial, sans-serif'>${label}</text>
    <text x='208' y='124' text-anchor='end' font-size='9' fill='#ffffff' opacity='0.8' font-family='Segoe UI, Arial, sans-serif'>${subtitle}</text>
</g>
</svg>`;
    return `data:image/svg+xml;utf8,${encodeURIComponent(svg)}`;
}

const MOCK_WORKIQ_RESPONDERS: MockWorkIQResponder[] = [
    { id: "wk-001", name: "Aline Laurent", role: "Field Reliability Engineer", skills: ["Gearbox"], confidenceBySkill: { Gearbox: 0.92, Generator: 0.58 }, siteCoverage: ["SITE-TX", "SITE-GB"], shift: "day", onCall: true, etaMin: 28, photo: svgAvatar("Aline Laurent", 1, "Field Reliability Engineer", "day", true) },
    { id: "wk-002", name: "Marc Delorme", role: "Generator Specialist", skills: ["Generator"], confidenceBySkill: { Gearbox: 0.42, Generator: 0.95 }, siteCoverage: ["SITE-DK", "SITE-GB", "SITE-MA"], shift: "night", onCall: true, etaMin: 35, photo: svgAvatar("Marc Delorme", 2, "Generator Specialist", "night", true) },
    { id: "wk-003", name: "Nora Haddad", role: "Remote Operations Lead", skills: ["Gearbox", "Generator"], confidenceBySkill: { Gearbox: 0.83, Generator: 0.8 }, siteCoverage: ["SITE-IN", "SITE-MA", "SITE-BR"], shift: "swing", onCall: true, etaMin: 18, photo: svgAvatar("Nora Haddad", 3, "Remote Operations Lead", "swing", true) },
    { id: "wk-004", name: "Victor Klein", role: "Mechanical Maintainer", skills: ["Gearbox"], confidenceBySkill: { Gearbox: 0.86, Generator: 0.44 }, siteCoverage: ["SITE-DK", "SITE-TX"], shift: "day", onCall: false, etaMin: 41, photo: svgAvatar("Victor Klein", 4, "Mechanical Maintainer", "day", false) },
    { id: "wk-005", name: "Sofia Ribeiro", role: "Grid & Conversion Engineer", skills: ["Generator"], confidenceBySkill: { Gearbox: 0.52, Generator: 0.9 }, siteCoverage: ["SITE-BR", "SITE-TX", "SITE-IN"], shift: "night", onCall: true, etaMin: 32, photo: svgAvatar("Sofia Ribeiro", 5, "Grid & Conversion Engineer", "night", true) },
];

const MOCK_WIND_EVIDENCE: MockWindEvidence[] = [
    { id: "wf-ev-gearbox-01", label: "Gearbox oil trace", component: "Gearbox", image: svgMockFieldCapture("Gearbox oil trace", 1, "Gearbox"), capturedAt: "2026-07-14T07:21:00Z" },
    { id: "wf-ev-gearbox-02", label: "Vibration spectrum anomaly", component: "Gearbox", image: svgMockFieldCapture("Vibration spectrum anomaly", 2, "Gearbox"), capturedAt: "2026-07-14T07:24:00Z" },
    { id: "wf-ev-generator-01", label: "Generator thermal hotspot", component: "Generator", image: svgMockFieldCapture("Generator thermal hotspot", 3, "Generator"), capturedAt: "2026-07-14T07:26:00Z" },
    { id: "wf-ev-generator-02", label: "Converter cabinet alarm", component: "Generator", image: svgMockFieldCapture("Converter cabinet alarm", 4, "Generator"), capturedAt: "2026-07-14T07:29:00Z" },
];

function currentShiftByHour(hour: number): "day" | "swing" | "night" {
    if (hour >= 7 && hour < 15) {
        return "day";
    }
    if (hour >= 15 && hour < 23) {
        return "swing";
    }
    return "night";
}

function rankWorkIQResponders(
    responders: MockWorkIQResponder[],
    siteId: string,
    component: WorkOrderComponent,
    priority: WorkOrderPriority,
    opts?: {
        shift?: "day" | "swing" | "night" | "all";
        onCallOnly?: boolean;
        loadByResponder?: Record<string, number>;
    },
) {
    const priorityBoost = priority === "P1" ? 20 : priority === "P2" ? 10 : 0;
    return responders
        .filter((r) => {
            if (opts?.onCallOnly && !r.onCall) {
                return false;
            }
            if (opts?.shift && opts.shift !== "all" && r.shift !== opts.shift) {
                return false;
            }
            return true;
        })
        .map((r) => {
            const skillMatch = r.skills.includes(component);
            const siteMatch = r.siteCoverage.includes(siteId);
            const speedScore = Math.max(0, 40 - r.etaMin);
            const skillConfidence = Math.round((r.confidenceBySkill[component] ?? 0.4) * 100);
            const load = opts?.loadByResponder?.[r.id] ?? 0;
            const loadPenalty = Math.min(24, load * 5);
            const score = (skillMatch ? 38 : 10) + (siteMatch ? 22 : 8) + speedScore + Math.round(skillConfidence * 0.16) + priorityBoost - loadPenalty;
            const reason = [
                skillMatch ? `${component} certified (${skillConfidence}%)` : `cross-trained on ${component} (${skillConfidence}%)`,
                siteMatch ? "site familiar" : "regional backup",
                load > 0 ? `${load} active task${load > 1 ? "s" : ""}` : "immediately available",
                `ETA ${r.etaMin} min`,
            ].join(" · ");
            return { ...r, score, reason, skillConfidence, currentLoad: load };
        })
        .sort((a, b) => b.score - a.score) as RankedResponder[];
}

function prioritySlaMinutes(priority: WorkOrderPriority): number {
    if (priority === "P1") {
        return 30;
    }
    if (priority === "P2") {
        return 90;
    }
    return 240;
}

function elapsedMinutesSince(iso: string): number | null {
    const t = new Date(iso).getTime();
    if (!Number.isFinite(t)) {
        return null;
    }
    return Math.max(0, Math.round((Date.now() - t) / 60000));
}

// Work-order priority from current severity (anomaly score 0..1) and imminence
// (ticks-to-alarm from the escalation forecast; null when not trending up).
// P1 = act now, P2 = schedule soon, P3 = monitor.
export function derivePriority(anomalyScoreValue: number, etaToAlarmTicks: number | null): WorkOrderPriority {
    if (anomalyScoreValue >= 0.75 || (etaToAlarmTicks != null && etaToAlarmTicks <= 3)) {
        return "P1";
    }
    if (anomalyScoreValue >= 0.5 || (etaToAlarmTicks != null && etaToAlarmTicks <= 8)) {
        return "P2";
    }
    return "P3";
}

// Suspected component from the dominant abnormal signal, each normalised against
// its own warn->alarm band: vibration points at the mechanical drivetrain
// (gearbox), thermal load at the generator.
export function recommendComponent(nacelleTempC: number, vibrationMmS: number): WorkOrderComponent {
    const tempSeverity = (nacelleTempC - SIGNAL_METADATA.temp.warn) / Math.max(1, SIGNAL_METADATA.temp.alarm - SIGNAL_METADATA.temp.warn);
    const vibSeverity = (vibrationMmS - SIGNAL_METADATA.vibration.warn) / Math.max(1, SIGNAL_METADATA.vibration.alarm - SIGNAL_METADATA.vibration.warn);
    return vibSeverity >= tempSeverity ? "Gearbox" : "Generator";
}

// Hysteresis wrapper around recommendComponent: keeps the previously-shown component
// when the two signal severities are within `margin` of each other, so the probable
// cause (and the evidence/responders/priority derived from it) stops flip-flopping on
// every live refresh near the decision boundary.
export function recommendComponentStable(
    nacelleTempC: number,
    vibrationMmS: number,
    previous: WorkOrderComponent | null | undefined,
    margin = 0.18,
): WorkOrderComponent {
    const tempSeverity = (nacelleTempC - SIGNAL_METADATA.temp.warn) / Math.max(1, SIGNAL_METADATA.temp.alarm - SIGNAL_METADATA.temp.warn);
    const vibSeverity = (vibrationMmS - SIGNAL_METADATA.vibration.warn) / Math.max(1, SIGNAL_METADATA.vibration.alarm - SIGNAL_METADATA.vibration.warn);
    const raw: WorkOrderComponent = vibSeverity >= tempSeverity ? "Gearbox" : "Generator";
    if (!previous) {
        return raw;
    }
    return Math.abs(vibSeverity - tempSeverity) < margin ? previous : raw;
}

// Ids of turbines that transitioned into "alarm" since the previous status snapshot.
export function newlyAlarmed(prev: Record<string, TurbineStatus>, turbines: { id: string; status: TurbineStatus }[]): string[] {
    return turbines.filter((t) => t.status === "alarm" && prev[t.id] !== "alarm").map((t) => t.id);
}

type ViewKey = "vision" | "report" | "powerbi" | "map" | "twin" | "sites" | "alerts" | "graph" | "analytics" | "operations" | "ask";

const NAV: { key: ViewKey; label: string; icon: string }[] = [
    { key: "vision", label: "Vision Vent", icon: "💨" },
    { key: "report", label: "Fleet Report", icon: "▤" },
    { key: "powerbi", label: "Power BI", icon: "📈" },
    { key: "map", label: "Map", icon: "🗺" },
    { key: "sites", label: "Sites", icon: "🏢" },
    { key: "analytics", label: "Analytics", icon: "📊" },
    { key: "twin", label: "Digital Twin", icon: "🌀" },
    { key: "graph", label: "Graph", icon: "🕸" },
    { key: "ask", label: "Ask IQ", icon: "💬" },
    { key: "alerts", label: "Alerts", icon: "🚨" },
    { key: "operations", label: "Operations", icon: "🛠" },
];

const NAV_GROUPS: { title: string; keys: ViewKey[] }[] = [
    { title: "Monitor", keys: ["vision", "report", "powerbi", "map", "sites", "analytics"] },
    { title: "Diagnose", keys: ["twin", "graph", "ask"] },
    { title: "Act", keys: ["alerts", "operations"] },
];

const VIEW_META: Record<ViewKey, { title: string; subtitle: string }> = {
    vision: { title: "Vision Vent", subtitle: "Wind, power output, and turbine health across the fleet." },
    report: { title: "Fleet Report", subtitle: "Filter farm performance and inspect individual turbines." },
    powerbi: { title: "Power BI Report", subtitle: "Open the governed WindTurbine Demo report in the Fabric app." },
    map: { title: "Global Fleet Map", subtitle: "Live situational awareness across all wind corridors." },
    twin: { title: "Turbine Digital Twin", subtitle: "Interactive component-level diagnostics and tuning." },
    sites: { title: "Site Intelligence", subtitle: "Compare performance, quality, and anomalies by site." },
    alerts: { title: "Alert Triage", subtitle: "Prioritize risk, acknowledge incidents, and dispatch fast." },
    graph: { title: "Ontology Graph", subtitle: "Trace asset links, properties, and operational context." },
    analytics: { title: "Performance Analytics", subtitle: "Track trends, deltas, and output behavior over time." },
    operations: { title: "Operations Deck", subtitle: "Coordinate work orders, notes, and control actions." },
    ask: { title: "Ask Fabric IQ", subtitle: "Natural language insights over telemetry and ontology data." },
};

// Parse the URL hash (#/view/turbineId) into a shareable route.
export function parseHash(): { view?: ViewKey; selectedId?: string } {
    if (typeof window === "undefined") {
        return {};
    }
    const raw = window.location.hash.replace(/^#\/?/, "");
    const [v, id] = raw.split("/");
    const view = NAV.some((n) => n.key === v) ? (v as ViewKey) : undefined;
    return { view, selectedId: id ? decodeURIComponent(id) : undefined };
}

const SUGGESTED = [
    "Which site has the highest output now?",
    "Any turbines in alarm?",
    "Which turbine has the most vibration?",
    "What is the hottest nacelle?",
    "Peak wind right now?",
    "How many turbines total?",
];

const FABRIC_IQ_QUESTIONS = [
    "Compare average capacity factor by wind farm for the latest complete month with data.",
    "Show maintenance event counts and costs by wind farm for the latest year with data.",
    "How did average wind speed change month over month?",
];

function NavRail({ view, onChange, badges }: { view: ViewKey; onChange: (v: ViewKey) => void; badges?: Partial<Record<ViewKey, number>> }) {
    const navByKey = new Map<ViewKey, { key: ViewKey; label: string; icon: string }>(NAV.map((n) => [n.key, n]));
    const navButton = (n: { key: ViewKey; label: string; icon: string }) => {
        const badge = badges?.[n.key] ?? 0;
        return (
            <button
                key={n.key}
                type="button"
                onClick={() => onChange(n.key)}
                aria-current={view === n.key ? "page" : undefined}
                aria-label={badge > 0 ? `${n.label}, ${badge} active` : n.label}
                className={`mx-2 flex items-center gap-3 rounded-lg px-3 py-2 text-left text-sm transition-all duration-200 ${view === n.key ? "nav-active-item text-white shadow-[0_8px_20px_rgba(7,89,133,0.18)]" : "text-muted-foreground hover:-translate-y-[1px] hover:bg-accent hover:text-primary"}`}
            >
                <span aria-hidden="true" className="text-lg leading-none">{n.icon}</span>
                <span className="inline md:inline">{n.label}</span>
                {view === n.key && <span aria-hidden="true" className="nav-active-dot" />}
                {badge > 0 && (
                    <span aria-hidden="true" className="ml-auto rounded-full bg-[#d85c57] px-1.5 text-[10px] font-semibold leading-4 text-white">{badge}</span>
                )}
            </button>
        );
    };

    return (
        <nav aria-label="Primary views" className="nav-wow flex w-full flex-row gap-1 overflow-x-auto border-b border-border bg-card px-2 py-2 md:w-52 md:flex-col md:overflow-visible md:border-b-0 md:border-r md:px-0 md:py-3">
            <div className="flex w-max flex-row gap-1 md:hidden">
                {NAV.map((n) => navButton(n))}
            </div>
            <div className="hidden md:flex md:flex-col md:gap-2">
                {NAV_GROUPS.map((group) => (
                    <div key={group.title} className="space-y-1">
                        <p className="px-4 text-[10px] uppercase tracking-[0.16em] text-muted-foreground">{group.title}</p>
                        <div className="space-y-0.5">
                            {group.keys.map((key) => {
                                const nav = navByKey.get(key);
                                return nav ? navButton(nav) : null;
                            })}
                        </div>
                    </div>
                ))}
            </div>
        </nav>
    );
}

function KpiPill({ label, value, color }: { label: string; value: string; color?: string }) {
    return (
        <div className="metric-wow tile-uniform kpi-tile rounded-lg border border-border bg-card px-3 py-2">
            <p className="tile-label text-[10px] uppercase tracking-wide text-muted-foreground">{label}</p>
            <p className="tile-value text-lg font-semibold leading-tight" style={color ? { color } : undefined}>{value}</p>
        </div>
    );
}

function MetricCard({ label, value, sub, accent = "text-primary" }: { label: string; value: string; sub?: string; accent?: string }) {
    return (
        <div className="panel-wow tile-uniform metric-card-tile rounded-lg border border-border bg-card p-3 shadow-[0_8px_24px_rgba(18,50,75,0.08)]">
            <p className="tile-label text-xs uppercase tracking-wide text-muted-foreground">{label}</p>
            <p className={`tile-value mt-1 text-2xl font-semibold ${accent}`}>{value}</p>
            {sub && <p className="tile-sub text-xs text-muted-foreground">{sub}</p>}
        </div>
    );
}

function Panel({ title, action, children }: { title: string; action?: ReactNode; children: ReactNode }) {
    return (
        <div className="panel-wow tile-uniform panel-tile rounded-lg border border-border bg-card p-3 shadow-[0_8px_24px_rgba(18,50,75,0.08)]">
            <div className="mb-2 flex items-center justify-between">
                <p className="text-xs uppercase tracking-wide text-muted-foreground">{title}</p>
                {action}
            </div>
            {children}
        </div>
    );
}

function BarList({ items }: { items: { label: string; value: number; display: string; color: string }[] }) {
    if (items.length === 0) {
        return <p className="text-xs text-muted-foreground">No data for the current filter.</p>;
    }
    const max = Math.max(1, ...items.map((i) => i.value));
    return (
        <ul className="space-y-2">
            {items.map((i) => (
                <li key={i.label}>
                    <div className="flex justify-between text-xs">
                        <span className="text-muted-foreground">{i.label}</span>
                        <span className="text-foreground">{i.display}</span>
                    </div>
                    <div className="mt-1 h-2 rounded bg-accent">
                        <div className="h-2 rounded" style={{ width: `${(i.value / max) * 100}%`, background: i.color }} />
                    </div>
                </li>
            ))}
        </ul>
    );
}

export interface DonutSegment {
    label: string;
    color: string;
    value: number;
    fraction: number;
    offset: number;
}

// Pure helper: turn weighted items into cumulative donut arc segments (fractions sum to 1).
export function donutSegments(items: { label: string; value: number; color: string }[]): DonutSegment[] {
    const total = items.reduce((sum, i) => sum + Math.max(0, i.value), 0);
    if (total <= 0) {
        return [];
    }
    let offset = 0;
    return items.map((i) => {
        const fraction = Math.max(0, i.value) / total;
        const seg: DonutSegment = { label: i.label, color: i.color, value: i.value, fraction, offset };
        offset += fraction;
        return seg;
    });
}

function DonutChart({ items, unit }: { items: { label: string; value: number; display: string; color: string }[]; unit: string }) {
    const segs = donutSegments(items);
    if (segs.length === 0) {
        return <p className="text-xs text-muted-foreground">No data for the current filter.</p>;
    }
    const total = items.reduce((sum, i) => sum + Math.max(0, i.value), 0);
    const size = 132;
    const stroke = 18;
    const r = (size - stroke) / 2;
    const circ = 2 * Math.PI * r;
    return (
        <div className="flex items-center gap-4">
            <svg width={size} height={size} viewBox={`0 0 ${size} ${size}`} className="shrink-0">
                <circle cx={size / 2} cy={size / 2} r={r} fill="none" stroke="var(--wind-border)" strokeWidth={stroke} />
                <g transform={`rotate(-90 ${size / 2} ${size / 2})`}>
                    {segs.map((s) => (
                        <circle
                            key={s.label}
                            cx={size / 2}
                            cy={size / 2}
                            r={r}
                            fill="none"
                            stroke={s.color}
                            strokeWidth={stroke}
                            strokeDasharray={`${s.fraction * circ} ${circ - s.fraction * circ}`}
                            strokeDashoffset={-s.offset * circ}
                        >
                            <title>{`${s.label}: ${(s.fraction * 100).toFixed(0)}%`}</title>
                        </circle>
                    ))}
                </g>
                <text x="50%" y="47%" textAnchor="middle" className="fill-foreground" style={{ fontSize: 17, fontWeight: 600 }}>
                    {total.toFixed(1)}
                </text>
                <text x="50%" y="60%" textAnchor="middle" className="fill-muted-foreground" style={{ fontSize: 9 }}>
                    {unit}
                </text>
            </svg>
            <ul className="flex-1 space-y-1 text-xs">
                {segs.map((s) => (
                    <li key={s.label} className="flex items-center justify-between gap-2">
                        <span className="flex items-center gap-1.5 truncate text-muted-foreground">
                            <span className="h-2 w-2 shrink-0 rounded-sm" style={{ background: s.color }} />
                            <span className="truncate">{s.label}</span>
                        </span>
                        <span className="shrink-0 text-foreground">{(s.fraction * 100).toFixed(0)}%</span>
                    </li>
                ))}
            </ul>
        </div>
    );
}

function ScatterPlot({
    points,
    xLabel,
    yLabel,
    xMax,
    yMax,
}: {
    points: { x: number; y: number; color: string; label: string }[];
    xLabel: string;
    yLabel: string;
    xMax: number;
    yMax: number;
}) {
    const W = 520;
    const H = 210;
    const padL = 42;
    const padR = 12;
    const padT = 10;
    const padB = 30;
    const iw = W - padL - padR;
    const ih = H - padT - padB;
    const sx = (x: number) => padL + (Math.min(x, xMax) / xMax) * iw;
    const sy = (y: number) => padT + ih - (Math.min(y, yMax) / yMax) * ih;
    const ticks = 4;
    if (points.length === 0) {
        return <p className="text-xs text-muted-foreground">No data for the current filter.</p>;
    }
    return (
        <svg viewBox={`0 0 ${W} ${H}`} className="w-full">
            {Array.from({ length: ticks + 1 }).map((_, i) => {
                const v = (yMax / ticks) * i;
                const y = sy(v);
                return (
                    <g key={`y${i}`}>
                        <line x1={padL} y1={y} x2={W - padR} y2={y} stroke="var(--wind-border)" strokeWidth={1} />
                        <text x={padL - 6} y={y + 3} textAnchor="end" className="fill-muted-foreground" style={{ fontSize: 8 }}>
                            {Math.round(v)}
                        </text>
                    </g>
                );
            })}
            {Array.from({ length: ticks + 1 }).map((_, i) => {
                const v = (xMax / ticks) * i;
                const x = sx(v);
                return (
                    <text key={`x${i}`} x={x} y={H - padB + 13} textAnchor="middle" className="fill-muted-foreground" style={{ fontSize: 8 }}>
                        {Math.round(v)}
                    </text>
                );
            })}
            {points.map((p, i) => (
                <circle key={i} cx={sx(p.x)} cy={sy(p.y)} r={4} fill={p.color} fillOpacity={0.9} stroke="#fff" strokeWidth={0.5}>
                    <title>{p.label}</title>
                </circle>
            ))}
            <text x={padL + iw / 2} y={H - 4} textAnchor="middle" className="fill-muted-foreground" style={{ fontSize: 9 }}>
                {xLabel}
            </text>
            <text x={12} y={padT + ih / 2} textAnchor="middle" transform={`rotate(-90 12 ${padT + ih / 2})`} className="fill-muted-foreground" style={{ fontSize: 9 }}>
                {yLabel}
            </text>
        </svg>
    );
}

function HealthBar({ healthy, warning, alarm }: { healthy: number; warning: number; alarm: number }) {
    const total = Math.max(1, healthy + warning + alarm);
    return (
        <div className="flex h-3 overflow-hidden rounded">
            <div style={{ width: `${(healthy / total) * 100}%`, background: STATUS_COLORS.healthy }} />
            <div style={{ width: `${(warning / total) * 100}%`, background: STATUS_COLORS.warning }} />
            <div style={{ width: `${(alarm / total) * 100}%`, background: STATUS_COLORS.alarm }} />
        </div>
    );
}

function Meter({ label, value, unit, max, warn, alarm, property }: { label: string; value: number; unit: string; max: number; warn: number; alarm: number; property?: string }) {
    const pct = Math.max(0, Math.min(100, (value / max) * 100));
    const color = value >= alarm ? STATUS_COLORS.alarm : value >= warn ? STATUS_COLORS.warning : STATUS_COLORS.healthy;
    const bandHint = property
        ? `${property} · warn \u2265 ${warn}${unit} · alarm \u2265 ${alarm}${unit}`
        : undefined;
    return (
        <div title={bandHint}>
            <div className="flex justify-between text-xs">
                <span className="text-muted-foreground">{label}</span>
                <span className="text-foreground">{value} {unit}</span>
            </div>
            <div className="mt-1 h-2 rounded bg-accent">
                <div className="h-2 rounded" style={{ width: `${pct}%`, background: color }} />
            </div>
        </div>
    );
}

function RelationshipGraph({ turbines, sites, selectedId, statusFilter, onSelect }: {
    turbines: TurbineTelemetry[];
    sites: WindSite[];
    selectedId: string;
    statusFilter: StatusFilter;
    onSelect: (id: string) => void;
}) {
    const W = 1000;
    const H = 680;
    const cx = W / 2;
    const cy = H / 2;
    const [zoom, setZoom] = useState(1);
    const [pan, setPan] = useState({ x: 0, y: 0 });
    const [hovered, setHovered] = useState<string | null>(null);
    const [hoveredSite, setHoveredSite] = useState<string | null>(null);
    const dragRef = useRef<{ x: number; y: number; px: number; py: number } | null>(null);

    const nSites = Math.max(sites.length, 1);
    const sitePos = sites.map((s, i) => {
        const a = (Math.PI * 2 * i) / nSites - Math.PI / 2;
        return { id: s.id, name: s.name, x: cx + Math.cos(a) * 210, y: cy + Math.sin(a) * 210, a };
    });
    const sitePosById = new Map(sitePos.map((p) => [p.id, p]));
    const matches = (t: TurbineTelemetry) => statusFilter === "all" || t.status === statusFilter;
    const hoveredSiteId = hoveredSite ?? (hovered ? turbines.find((t) => t.id === hovered)?.siteId : undefined);

    // Pre-place every turbine so we can anchor the signal drill-down for the selection.
    const placed = sites.flatMap((s) => {
        const sp = sitePosById.get(s.id);
        if (!sp) {
            return [] as { t: TurbineTelemetry; sp: typeof sitePos[number]; x: number; y: number; a: number }[];
        }
        const local = turbines.filter((t) => t.siteId === s.id);
        const spread = Math.PI * 0.95;
        return local.map((t, j) => {
            const a = sp.a + (spread * (j - (local.length - 1) / 2)) / Math.max(local.length, 1);
            return { t, sp, x: sp.x + Math.cos(a) * 96, y: sp.y + Math.sin(a) * 96, a };
        });
    });
    const selectedPlaced = placed.find((p) => p.t.id === selectedId);

    const onWheel = (e: ReactWheelEvent<SVGSVGElement>) => {
        e.preventDefault();
        setZoom((z) => Math.min(3, Math.max(0.5, z - e.deltaY * 0.0012)));
    };
    const onPointerDown = (e: ReactPointerEvent<SVGSVGElement>) => {
        dragRef.current = { x: e.clientX, y: e.clientY, px: pan.x, py: pan.y };
    };
    const onPointerMove = (e: ReactPointerEvent<SVGSVGElement>) => {
        const d = dragRef.current;
        if (!d) {
            return;
        }
        setPan({ x: d.px + (e.clientX - d.x), y: d.py + (e.clientY - d.y) });
    };
    const endDrag = () => { dragRef.current = null; };

    return (
        <svg
            viewBox={`0 0 ${W} ${H}`}
            className="h-full w-full cursor-grab touch-none select-none active:cursor-grabbing"
            onWheel={onWheel}
            onPointerDown={onPointerDown}
            onPointerMove={onPointerMove}
            onPointerUp={endDrag}
            onPointerLeave={endDrag}
        >
            <g transform={`translate(${pan.x} ${pan.y}) scale(${zoom})`}>
                {sitePos.map((p) => {
                    const lit = p.id === hoveredSiteId;
                    return (
                        <g key={`fe-${p.id}`}>
                            <line x1={cx} y1={cy} x2={p.x} y2={p.y} stroke={lit ? "#075985" : "#9bc5db"} strokeWidth={2} opacity={hoveredSiteId ? (lit ? 1 : 0.18) : 1} />
                            {lit && (
                                <text x={(cx + p.x) / 2} y={(cy + p.y) / 2 - 4} textAnchor="middle" fontSize={10} fill="var(--wind-blue)" className="italic">operates</text>
                            )}
                        </g>
                    );
                })}
                {placed.map(({ t, sp, x: tx, y: ty }) => {
                    const sel = t.id === selectedId;
                    const on = matches(t);
                    let opacity = on ? 1 : 0.1;
                    if (hovered && hovered !== t.id) {
                        opacity = Math.min(opacity, 0.22);
                    }
                    return (
                        <g
                            key={t.id}
                            onClick={() => { if (on) { onSelect(t.id); } }}
                            onMouseEnter={() => setHovered(t.id)}
                            onMouseLeave={() => setHovered(null)}
                            className={on ? "cursor-pointer" : "cursor-default"}
                            opacity={opacity}
                        >
                            <line x1={sp.x} y1={sp.y} x2={tx} y2={ty} stroke={hovered === t.id ? STATUS_TEXT_COLORS[t.status] : "#9bc5db"} strokeWidth={hovered === t.id ? 2 : 1.2} />
                            {hovered === t.id && (
                                <text x={(sp.x + tx) / 2} y={(sp.y + ty) / 2 - 3} textAnchor="middle" fontSize={9} fill="var(--wind-muted)" className="italic">hosts</text>
                            )}
                            <circle cx={tx} cy={ty} r={sel || hovered === t.id ? 9 : 6} fill={STATUS_TEXT_COLORS[t.status]} stroke={sel ? "#075985" : "#fff"} strokeWidth={sel ? 2 : 1} />
                            {sel && <text x={tx} y={ty - 14} textAnchor="middle" fontSize={10} fill="var(--wind-ink)">{t.id.slice(-5)}</text>}
                        </g>
                    );
                })}
                {selectedPlaced && (() => {
                    const { t, x: sx, y: sy, a } = selectedPlaced;
                    const comps = TWIN_PARTS;
                    const spread = Math.PI * 0.9;
                    const n = comps.length;
                    const severity = (s: TurbineStatus) => (s === "alarm" ? 2 : s === "warning" ? 1 : 0);
                    return (
                        <g>
                            {comps.map((comp, k) => {
                                const ca = a + (spread * (k - (n - 1) / 2)) / n;
                                const cxp = sx + Math.cos(ca) * 80;
                                const cyp = sy + Math.sin(ca) * 80;
                                const devices = TWIN_COMPONENT_DEVICES[comp.key as TwinPartKey] ?? [];
                                const worst = devices.reduce<TurbineStatus>((acc, d) => (severity(d.status(t)) > severity(acc) ? d.status(t) : acc), "healthy");
                                const compColor = STATUS_TEXT_COLORS[worst];
                                const labelAbove = cyp < sy;
                                return (
                                    <g key={comp.key}>
                                        <title>{`${comp.caption} — ${devices.length} device(s)`}</title>
                                        <line x1={sx} y1={sy} x2={cxp} y2={cyp} stroke="#9bc5db" strokeWidth={1.5} />
                                        <circle cx={cxp} cy={cyp} r={6.5} fill="#fff" stroke={compColor} strokeWidth={1.8} />
                                        <text x={cxp} y={cyp + (labelAbove ? -10 : 16)} textAnchor="middle" fontSize={9} fill="var(--wind-ink)">{comp.caption}</text>
                                        {devices.map((dev, m) => {
                                            const da = ca + 0.42 * (m - (devices.length - 1) / 2);
                                            const dxp = cxp + Math.cos(da) * 60;
                                            const dyp = cyp + Math.sin(da) * 60;
                                            const st = dev.status(t);
                                            const color = STATUS_TEXT_COLORS[st];
                                            const devAbove = dyp < cyp;
                                            return (
                                                <g key={dev.key}>
                                                    <title>{`${dev.label} · ${dev.property} = ${dev.value(t)} ${dev.unit} · ${st}`}</title>
                                                    <line x1={cxp} y1={cyp} x2={dxp} y2={dyp} stroke="#9bc5db" strokeWidth={1} strokeDasharray="3 3" />
                                                    <circle cx={dxp} cy={dyp} r={4.2} fill={color} stroke="#fff" strokeWidth={1} />
                                                    <text x={dxp} y={dyp + (devAbove ? -6 : 12)} textAnchor="middle" fontSize={8} fill="var(--wind-muted)">{dev.label}</text>
                                                </g>
                                            );
                                        })}
                                    </g>
                                );
                            })}
                        </g>
                    );
                })()}
                {sitePos.map((p, i) => (
                    <g
                        key={p.id}
                        onMouseEnter={() => setHoveredSite(p.id)}
                        onMouseLeave={() => setHoveredSite(null)}
                        className="cursor-pointer"
                    >
                        <circle cx={p.x} cy={p.y} r={16} fill="#e8f4fc" stroke={SITE_CHART_COLORS[i % SITE_CHART_COLORS.length]} strokeWidth={2.5} />
                        <text x={p.x} y={p.y - 22} textAnchor="middle" fontSize={13} fill="var(--wind-ink)">{p.name}</text>
                    </g>
                ))}
                <circle cx={cx} cy={cy} r={24} fill="#075985" stroke="#a9cadd" strokeWidth={3} />
                <text x={cx} y={cy + 4} textAnchor="middle" fontSize={13} fill="#fff">Fleet</text>
            </g>
        </svg>
    );
}

function App() {
    const dataAgentWebUrl = import.meta.env.VITE_DATA_AGENT_WEB_URL?.trim();
    const isDataAgentWebUrlAllowed = dataAgentWebUrl
        && /^https:\/\/(?:app\.fabric\.microsoft\.com|msit\.fabric\.microsoft\.com|app\.powerbi\.com|msit\.powerbi\.com)(?:\/|$)/i.test(dataAgentWebUrl);
    const initialRoute = parseHash();
    const [seed, setSeed] = useState(0);
    const [selectedId, setSelectedId] = useState(initialRoute.selectedId ?? "SITE-TX-WT-01");
    const [view, setView] = useState<ViewKey>(initialRoute.view ?? "vision");
    const [missionTab, setMissionTab] = useState<"overview" | "risk" | "actions">("overview");
    const [detailOpen, setDetailOpen] = useState(false);
    const [focusedTwinPart, setFocusedTwinPart] = useState<TwinPartKey | null>(null);
    const [focusedTwinDevice, setFocusedTwinDevice] = useState<TwinDeviceKey | null>(null);
    // Parent-driven twin focus used by the guided demo to visibly click/zoom a part.
    const [demoFocusPart, setDemoFocusPart] = useState<TwinPartKey | null>(null);
    const [twinDeviceGraph, setTwinDeviceGraph] = useState<Record<TwinPartKey, TwinDeviceNode[]>>(TWIN_COMPONENT_DEVICES);
    const [twinDeviceRows, setTwinDeviceRows] = useState<TurbineDeviceRecord[]>([]);
    const [deviceDraft, setDeviceDraft] = useState<TwinDeviceDraft | null>(null);
    const [deviceDraftDirty, setDeviceDraftDirty] = useState(false);
    const [deviceSaveBusy, setDeviceSaveBusy] = useState(false);
    const [deviceSaveMessage, setDeviceSaveMessage] = useState<string | null>(null);

    const live = true;
    const refreshMs = 2500;
    const [siteFilter, setSiteFilter] = useState("all");
    const [statusFilter, setStatusFilter] = useState<StatusFilter>("all");
    const [search, setSearch] = useState("");

    const [question, setQuestion] = useState("");
    const [askSource, setAskSource] = useState<AskSource>("auto");
    const [askLoading, setAskLoading] = useState(false);
    const [askError, setAskError] = useState<string | null>(null);
    const [askResult, setAskResult] = useState<AskResult | null>(null);
    const [askConversation, setAskConversation] = useState<{ question: string; result: AskResult }[]>([]);
    const askThreadRef = useRef<HTMLDivElement>(null);
    const [askHistory, setAskHistory] = useState<AskHistoryEntry[]>([]);
    const [agentCheckLoading, setAgentCheckLoading] = useState(false);
    const [agentCheckResult, setAgentCheckResult] = useState<DataAgentConnectionResult | null>(null);
    const askCacheRef = useRef<Map<string, { at: number; result: AskResult }>>(new Map());
    useEffect(() => {
        if (view === "ask" && askConversation.length > 0) {
            askThreadRef.current?.scrollIntoView?.({ block: "end" });
        }
    }, [askConversation, view]);
    const [writebackMessage, setWritebackMessage] = useState<string | null>(null);
    const [ackLog, setAckLog] = useState<Record<string, { at: string; by: string }>>(() => JSON.parse(window.localStorage.getItem("wind-ack-log") ?? "{}"));
    const [ackMessage, setAckMessage] = useState<string | null>(null);
    const [operatorRole, setOperatorRole] = useState<OperatorRole>(() => normalizeOperatorRole(window.localStorage.getItem("wind-operator-role")));
    const [showAcked, setShowAcked] = useState(false);
    const [graphFilter, setGraphFilter] = useState<StatusFilter>("all");
    const [graphNonce, setGraphNonce] = useState(0);
    const [autoLogCount, setAutoLogCount] = useState(0);
    const prevStatusRef = useRef<Record<string, TurbineStatus>>({});
    const autoLoggedRef = useRef<Set<string>>(new Set());
    const autoInitRef = useRef(false);
    const anomalyHistRef = useRef<Map<string, number[]>>(new Map());
    const componentStickyRef = useRef<Record<string, WorkOrderComponent>>({});

    const [powerHistory, setPowerHistory] = useState<number[]>([]);
    const historyKeyRef = useRef(selectedId);

    const [notes, setNotes] = useState<DispatchNoteRecord[]>([]);
    const [notesLoading, setNotesLoading] = useState(false);
    const [thresholdsPublished, setThresholdsPublished] = useState<number | null>(null);
    const [thresholdNonce, setThresholdNonce] = useState(0);

    const [forecastHorizon, setForecastHorizon] = useState(5);
    const [simCurtail, setSimCurtail] = useState(0);
    const [simDowntime, setSimDowntime] = useState(0);
    const [simHorizon, setSimHorizon] = useState(12);
    const [maintenanceOrders, setMaintenanceOrders] = useState<MaintenanceOrderRecord[]>([]);
    const [woAssignee, setWoAssignee] = useState("");
    const [woMessage, setWoMessage] = useState<string | null>(null);
    const [autoPlayRunning, setAutoPlayRunning] = useState(false);
    const [demoScriptStep, setDemoScriptStep] = useState<DemoScriptStepId | "idle">("idle");
    const [demoRunLog, setDemoRunLog] = useState<MissionReportEvent[]>([]);
    const [runHistory, setRunHistory] = useState<MissionReport[]>(() => {
        try {
            return JSON.parse(window.localStorage.getItem("wind-run-history") ?? "[]") as MissionReport[];
        } catch {
            return [];
        }
    });
    const [demoPanelOpen, setDemoPanelOpen] = useState(false);
    const [demoStepIndex, setDemoStepIndex] = useState(0);
    const [demoIntroOpen, setDemoIntroOpen] = useState(false);
    const [reportModal, setReportModal] = useState<MissionReport | null>(null);
    const [techPopupOpen, setTechPopupOpen] = useState(false);
    const [techPopupResponderId, setTechPopupResponderId] = useState<string | null>(null);
    const [selectedEvidenceId, setSelectedEvidenceId] = useState(MOCK_WIND_EVIDENCE[0]?.id ?? "");
    const [responderShiftFilter, setResponderShiftFilter] = useState<"all" | "day" | "swing" | "night">(() => currentShiftByHour(new Date().getHours()));
    const [onCallOnly, setOnCallOnly] = useState(true);
    const [responderLoad, setResponderLoad] = useState<Record<string, number>>(() => JSON.parse(window.localStorage.getItem("wind-responder-load") ?? "{}"));
    const [escalationStage, setEscalationStage] = useState<EscalationStage>("none");
    const [demoRunCount, setDemoRunCount] = useState(0);
    const [historyWindow, setHistoryWindow] = useState<HistoryWindow>("6h");
    const [wbAction, setWbAction] = useState("Acknowledge");
    const [wbSetpoint, setWbSetpoint] = useState("");
    const [wbNote, setWbNote] = useState("");
    const canWriteback = canManageDispatch(operatorRole);
    const historyLimit = historyPointLimit(historyWindow);

    useEffect(() => {
        window.localStorage.setItem("wind-operator-role", operatorRole);
    }, [operatorRole]);

    useEffect(() => {
        window.localStorage.setItem("wind-responder-load", JSON.stringify(responderLoad));
    }, [responderLoad]);

    useEffect(() => {
        if (!live) {
            return;
        }
        const id = window.setInterval(() => setSeed((v) => v + 1), refreshMs);
        return () => window.clearInterval(id);
    }, [live, refreshMs]);

    useEffect(() => {
        if (isLocalDemoMode()) {
            return;
        }
        ensureOntologySites(
            SITES.map((s) => ({
                siteId: s.id,
                name: s.name,
                country: s.country,
                latitude: s.lat,
                longitude: s.lon,
                capacityMw: s.capacityMw,
            })),
        ).catch(() => {
            /* backend not ready — seeding is best-effort */
        });
    }, []);

    useEffect(() => {
        if (isLocalDemoMode()) {
            return;
        }
        let cancelled = false;
        const seeds = twinDeviceSeeds(TWIN_COMPONENT_DEVICES);
        void (async () => {
            try {
                await ensureTurbineDevices(seeds);
                const rows = await listTurbineDevices();
                if (cancelled) {
                    return;
                }
                if (rows.length > 0) {
                    setTwinDeviceRows(rows);
                    setTwinDeviceGraph(mergeTwinDeviceGraph(rows, TWIN_COMPONENT_DEVICES));
                }
            } catch {
                /* backend unavailable — continue using bundled device graph */
            }
        })();
        return () => {
            cancelled = true;
        };
    }, []);

    useEffect(() => {
        if (isLocalDemoMode()) {
            return;
        }
        let cancelled = false;
        ensureSignalThresholds(thresholdRows())
            .then(setThresholdsPublished)
            .catch(() => {
                /* backend not ready — publishing thresholds is best-effort */
            })
            .finally(() => {
                // Consume the published bands so operator-tuned thresholds drive
                // classification at runtime. Fallback-safe: an unreachable backend
                // leaves the compiled-in defaults untouched.
                listSignalThresholds()
                    .then((rows) => {
                        if (cancelled) return;
                        if (applyThresholdOverrides(rows) > 0) {
                            setThresholdNonce((v) => v + 1);
                        }
                    })
                    .catch(() => {
                        /* backend not ready — keep static default bands */
                    });
            });
        return () => {
            cancelled = true;
        };
    }, []);

    const syntheticTurbines = useMemo(() => buildFarm(seed), [seed, thresholdNonce]);
    const liveView = useLiveTelemetry();
    const turbines = liveView?.turbines ?? syntheticTurbines;
    const sites = liveView?.sites ?? SITES;
    const selected = turbines.find((t) => t.id === selectedId) ?? turbines[0];

    useEffect(() => {
        setFocusedTwinPart(null);
        setFocusedTwinDevice(null);
    }, [selectedId]);

    useEffect(() => {
        setDeviceSaveMessage(null);
        if (!focusedTwinPart || !focusedTwinDevice) {
            setDeviceDraft(null);
            setDeviceDraftDirty(false);
            return;
        }
        const componentDevices = twinDeviceGraph[focusedTwinPart] ?? [];
        const node = componentDevices.find((d) => d.key === focusedTwinDevice);
        if (!node) {
            setDeviceDraft(null);
            setDeviceDraftDirty(false);
            return;
        }
        const row = twinDeviceRows.find((r) => r.deviceKey === focusedTwinDevice);
        const sortOrder = row?.sortOrder ?? componentDevices.findIndex((d) => d.key === focusedTwinDevice);
        setDeviceDraft(draftFromDevice(node, sortOrder));
        setDeviceDraftDirty(false);
    }, [focusedTwinDevice, focusedTwinPart, twinDeviceGraph, twinDeviceRows]);

    const openTurbine = useCallback((id: string) => {
        setSelectedId(id);
        setDetailOpen(true);
    }, []);

    const matchesFilter = useCallback(
        (t: TurbineTelemetry) =>
            (siteFilter === "all" || t.siteId === siteFilter) &&
            (statusFilter === "all" || t.status === statusFilter),
        [siteFilter, statusFilter],
    );

    const visibleTurbines = useMemo(() => turbines.filter(matchesFilter), [turbines, matchesFilter]);
    const dimmedIds = useMemo(
        () => new Set(turbines.filter((t) => !matchesFilter(t)).map((t) => t.id)),
        [turbines, matchesFilter],
    );
    const topPerformers = useMemo(
        () => [...visibleTurbines].sort((a, b) => b.powerKw - a.powerKw).slice(0, 3),
        [visibleTurbines],
    );

    const activeAlerts = useMemo(
        () => turbines.filter((t) => t.status !== "healthy").sort((a, b) => anomalyScore(b) - anomalyScore(a)),
        [turbines],
    );
    const anomalyWatch = useMemo(
        () => turbines.map((t) => ({ t, score: anomalyScore(t), forecast: forecastEscalation(anomalyHistRef.current.get(t.id) ?? []) })).sort((a, b) => b.score - a.score).slice(0, 6),
        [turbines],
    );

    // Maintain a short rolling window of each turbine's anomaly score so the watch
    // panel can project a trend (rising/falling) and an ETA-to-alarm from the slope.
    useEffect(() => {
        const hist = anomalyHistRef.current;
        const seen = new Set<string>();
        turbines.forEach((t) => {
            seen.add(t.id);
            const arr = hist.get(t.id) ?? [];
            arr.push(anomalyScore(t));
            if (arr.length > 12) {
                arr.shift();
            }
            hist.set(t.id, arr);
        });
        for (const id of hist.keys()) {
            if (!seen.has(id)) {
                hist.delete(id);
            }
        }
    }, [turbines]);

    // Hydrate anomaly-score history from persisted telemetry when live mode is on
    // so trend direction/ETA starts from recent context instead of a cold window.
    useEffect(() => {
        if (!isLiveTelemetryConfigured()) {
            return;
        }
        let cancelled = false;
        const idsToHydrate = turbines
            .map((t) => t.id)
            .filter((id) => (anomalyHistRef.current.get(id)?.length ?? 0) < 3);
        if (idsToHydrate.length === 0) {
            return;
        }
        void (async () => {
            const seeded = await Promise.all(
                idsToHydrate.map(async (id) => ({ id, scores: await fetchAnomalyScores(id, 12) })),
            );
            if (cancelled) {
                return;
            }
            seeded.forEach(({ id, scores }) => {
                if (!scores || scores.length === 0) {
                    return;
                }
                const current = anomalyHistRef.current.get(id) ?? [];
                if (current.length < 3) {
                    anomalyHistRef.current.set(id, scores.slice(-12));
                }
            });
        })();
        return () => {
            cancelled = true;
        };
    }, [turbines]);

    const unackedAlerts = useMemo(() => activeAlerts.filter((t) => !ackLog[t.id]), [activeAlerts, ackLog]);

    const fc = useMemo(
        () => forecastDetail(powerHistory, forecastHorizon),
        [powerHistory, forecastHorizon],
    );
    const forecast = fc.value;
    const multiForecast = useMemo(
        () => [3, 6, 12].map((h) => ({ h, ...forecastDetail(powerHistory, h) })),
        [powerHistory],
    );

    useEffect(() => {
        setPowerHistory((prev) => {
            const base = historyKeyRef.current === selectedId ? prev : [];
            historyKeyRef.current = selectedId;
            return [...base, selected.powerKw].slice(-historyLimit);
        });
    }, [historyLimit, selected.powerKw, selectedId]);

    // Seed the sparkline / forecast window from persisted Eventhouse-backed
    // history when a live semantic model is configured, so it reflects real
    // readings from the first render instead of a cold in-browser accumulation.
    // The synchronous append effect above resets to [] on selection change; this
    // async fetch lands afterwards and overwrites it, then live ticks append on
    // top. No-ops (returns null) when unconfigured, keeping the synthetic path.
    useEffect(() => {
        if (!isLiveTelemetryConfigured()) {
            return;
        }
        let cancelled = false;
        void (async () => {
            const history = await fetchPowerHistory(selectedId, historyLimit);
            if (cancelled || !history || history.length === 0) {
                return;
            }
            historyKeyRef.current = selectedId;
            setPowerHistory(history.slice(-historyLimit));
        })();
        return () => {
            cancelled = true;
        };
    }, [historyLimit, selectedId]);

    const loadNotes = useCallback(async () => {
        if (isLocalDemoMode()) {
            setNotes([]);
            return;
        }
        setNotesLoading(true);
        try {
            setNotes(await recentDispatchNotes(8));
        } catch {
            /* backend not ready — best effort */
        } finally {
            setNotesLoading(false);
        }
    }, []);

    const loadOrders = useCallback(async () => {
        if (isLocalDemoMode()) {
            setMaintenanceOrders([]);
            return;
        }
        try {
            setMaintenanceOrders(await recentMaintenanceOrders(10));
        } catch {
            /* backend not ready — best effort */
        }
    }, []);

    useEffect(() => {
        void loadOrders();
    }, [loadOrders]);

    const acknowledgeAlert = useCallback(async (t: TurbineTelemetry) => {
        if (!canWriteback) {
            setAckMessage("Viewer mode — switch to Operator to acknowledge alarms.");
            return;
        }
        const entry = { at: new Date().toISOString(), by: "operator" };
        setAckLog((prev) => {
            const next = { ...prev, [t.id]: entry };
            window.localStorage.setItem("wind-ack-log", JSON.stringify(next));
            return next;
        });
        setAckMessage(`Acknowledged ${t.id}…`);
        try {
            await saveDispatchNote({
                turbineId: t.id,
                siteId: t.siteId,
                status: t.status,
                powerKw: t.powerKw,
                note: `[Acknowledge] alert ack (temp ${t.nacelleTempC} C, vib ${t.vibrationMmS} mm/s)`,
                author: "operator",
                createdAt: new Date().toISOString(),
            });
            setAckMessage(`Acknowledged ${t.id} · written to ontology.`);
            void loadNotes();
        } catch {
            setAckMessage(`Acknowledged ${t.id} · saved locally (backend unreachable).`);
        }
    }, [canWriteback, loadNotes]);

    useEffect(() => {
        void loadNotes();
    }, [loadNotes]);

    useEffect(() => {
        window.history.replaceState(null, "", `#/${view}/${encodeURIComponent(selectedId)}`);
    }, [view, selectedId]);

    // Auto-write a DispatchNote the first time a turbine crosses into alarm.
    useEffect(() => {
        const prev = prevStatusRef.current;
        if (!autoInitRef.current) {
            turbines.forEach((t) => {
                prev[t.id] = t.status;
                if (t.status === "alarm") {
                    autoLoggedRef.current.add(t.id);
                }
            });
            autoInitRef.current = true;
            return;
        }
        const newlyAlarming: TurbineTelemetry[] = newlyAlarmed(prev, turbines)
            .filter((id) => !autoLoggedRef.current.has(id))
            .map((id) => turbines.find((t) => t.id === id))
            .filter((t): t is TurbineTelemetry => Boolean(t));
        newlyAlarming.forEach((t) => autoLoggedRef.current.add(t.id));
        turbines.forEach((t) => {
            if (t.status !== "alarm") {
                autoLoggedRef.current.delete(t.id);
            }
            prev[t.id] = t.status;
        });
        if (newlyAlarming.length === 0 || isLocalDemoMode()) {
            return;
        }
        setAutoLogCount((c) => c + newlyAlarming.length);
        void (async () => {
            for (const t of newlyAlarming) {
                try {
                    await saveDispatchNote({
                        turbineId: t.id,
                        siteId: t.siteId,
                        status: t.status,
                        powerKw: t.powerKw,
                        note: `[Auto] alarm onset (temp ${t.nacelleTempC} C, vib ${t.vibrationMmS} mm/s)`,
                        author: "system",
                        createdAt: new Date().toISOString(),
                    });
                } catch {
                    /* best effort — backend may be unreachable */
                }
                void postTeamsAlert({
                    id: t.id,
                    siteName: t.siteName,
                    status: t.status,
                    powerKw: t.powerKw,
                    detail: `temp ${t.nacelleTempC} C, vib ${t.vibrationMmS} mm/s`,
                });
            }
            void loadNotes();
        })();
    }, [turbines, loadNotes]);

    const handleSearch = useCallback(() => {
        const q = search.trim().toLowerCase();
        if (!q) {
            return;
        }
        const hit = turbines.find((t) => t.id.toLowerCase().includes(q));
        if (hit) {
            setSelectedId(hit.id);
        }
    }, [search, turbines]);

    const sitesSummary = useMemo(() => {
        return sites.map((site) => {
            const local = turbines.filter((t) => t.siteId === site.id);
            const sitePowerMw = local.reduce((sum, t) => sum + t.powerKw, 0) / 1000;
            const alarms = local.filter((t) => t.status === "alarm").length;
            const warnings = local.filter((t) => t.status === "warning").length;

            return {
                ...site,
                sitePowerMw,
                alarms,
                warnings,
            };
        });
    }, [turbines, sites]);

    const fleetPower = visibleTurbines.reduce((sum, t) => sum + t.powerKw, 0);
    const alarms = visibleTurbines.filter((t) => t.status === "alarm").length;
    const warnings = visibleTurbines.filter((t) => t.status === "warning").length;
    const healthy = visibleTurbines.length - alarms - warnings;

    const siteSummaries = useMemo(() => summarizeSites(turbines, sites), [turbines, sites]);

    const scenario = simulateScenario({ baselineKw: selected.powerKw, curtailmentPct: simCurtail, downtimeTicks: simDowntime, horizonTicks: simHorizon });

    const selectedForecast = forecastEscalation(anomalyHistRef.current.get(selected.id) ?? []);
    const suggestedPriority = derivePriority(anomalyScore(selected), selectedForecast.etaToAlarmTicks);
    const suggestedComponent = recommendComponentStable(selected.nacelleTempC, selected.vibrationMmS, componentStickyRef.current[selected.id]);
    componentStickyRef.current[selected.id] = suggestedComponent;
    const suggestedResponders = useMemo(
        () => rankWorkIQResponders(MOCK_WORKIQ_RESPONDERS, selected.siteId, suggestedComponent, suggestedPriority, {
            shift: responderShiftFilter,
            onCallOnly,
            loadByResponder: responderLoad,
        }),
        [onCallOnly, responderLoad, responderShiftFilter, selected.siteId, suggestedComponent, suggestedPriority],
    );
    const primaryResponder = suggestedResponders[0] ?? null;
    const responderAvailability = useMemo(
        () => summarizeResponderAvailability(suggestedResponders.map((r) => ({ shift: r.shift, onCall: r.onCall, currentLoad: r.currentLoad }))),
        [suggestedResponders],
    );
    const techPopupResponder = useMemo(
        () => suggestedResponders.find((r) => r.id === techPopupResponderId) ?? primaryResponder,
        [primaryResponder, suggestedResponders, techPopupResponderId],
    );
    const techPopupFocusComponent = useMemo(
        () => (techPopupResponder?.skills[0] ?? suggestedComponent) as WorkOrderComponent,
        [suggestedComponent, techPopupResponder],
    );
    const matchingEvidence = useMemo(
        () => MOCK_WIND_EVIDENCE.filter((ev) => ev.component === suggestedComponent),
        [suggestedComponent],
    );
    const selectedEvidence = useMemo(
        () => matchingEvidence.find((ev) => ev.id === selectedEvidenceId) ?? matchingEvidence[0] ?? null,
        [matchingEvidence, selectedEvidenceId],
    );
    const techPopupEvidence = useMemo(
        () => MOCK_WIND_EVIDENCE.find((ev) => ev.component === techPopupFocusComponent) ?? selectedEvidence,
        [selectedEvidence, techPopupFocusComponent],
    );
    const incidentStory = useMemo(() => {
        const lead = primaryResponder ? `${primaryResponder.name} (${primaryResponder.role})` : "No primary responder";
        const evidence = selectedEvidence ? `${selectedEvidence.label} captured ${new Date(selectedEvidence.capturedAt).toLocaleTimeString()}` : "No evidence selected";
        return `Incident detected on ${selected.id}: probable ${suggestedComponent}. Priority ${suggestedPriority}. Lead technician: ${lead}. Evidence: ${evidence}.`;
    }, [primaryResponder, selected.id, selectedEvidence, suggestedComponent, suggestedPriority]);
    const dispatchQuality = useMemo(() => {
        const checks = [
            { label: "Lead technician", ok: Boolean(primaryResponder) },
            { label: "Evidence attached", ok: Boolean(selectedEvidence) },
            { label: "Priority selected", ok: Boolean(suggestedPriority) },
            { label: "Story content", ok: incidentStory.length >= 80 },
        ];
        const passed = checks.filter((c) => c.ok).length;
        return { checks, score: Math.round((passed / checks.length) * 100) };
    }, [incidentStory, primaryResponder, selectedEvidence, suggestedPriority]);
    const escalationThreshold = suggestedPriority === "P1" ? 76 : suggestedPriority === "P2" ? 68 : 60;
    const needsEscalation = suggestedResponders.length === 0 || (suggestedResponders[0]?.score ?? 0) < escalationThreshold;
    const selectedOpenOrder = useMemo(
        () => maintenanceOrders.find((o) => o.turbineId === selected.id && o.status.toLowerCase() !== "closed"),
        [maintenanceOrders, selected.id],
    );
    const orderAgeMin = selectedOpenOrder ? elapsedMinutesSince(selectedOpenOrder.createdAt) : null;
    const orderPriority = (selectedOpenOrder?.priority as WorkOrderPriority | undefined) ?? suggestedPriority;
    const orderSlaMin = prioritySlaMinutes(orderPriority);
    const slaRemainingMin = orderAgeMin == null ? orderSlaMin : Math.max(0, orderSlaMin - orderAgeMin);
    const isSlaOverdue = orderAgeMin != null && orderAgeMin > orderSlaMin;
    const slaState = slaUrgency(orderAgeMin ?? 0, orderSlaMin);
    const slaTextColor = slaState.level === "ok" ? STATUS_TEXT_COLORS.healthy
        : slaState.level === "warning" ? STATUS_TEXT_COLORS.warning : STATUS_TEXT_COLORS.alarm;
    const escalationTimeline = buildEscalationTimeline(escalationStage, isSlaOverdue);
    const canEscalateRegional = escalationStage === "manager" && isSlaOverdue;
    const missionChallenge = useMemo(
        () => buildMissionChallenge({
            dispatchQualityScore: dispatchQuality.score,
            hasLeadTechnician: Boolean(primaryResponder),
            hasEvidence: Boolean(selectedEvidence),
            hasOpenOrder: Boolean(selectedOpenOrder),
            escalationStage,
            isSlaOverdue,
            demoRuns: demoRunCount,
        }),
        [demoRunCount, dispatchQuality.score, escalationStage, isSlaOverdue, primaryResponder, selectedEvidence, selectedOpenOrder],
    );
    useEffect(() => {
        if (matchingEvidence.length === 0) {
            return;
        }
        if (!matchingEvidence.some((ev) => ev.id === selectedEvidenceId)) {
            setSelectedEvidenceId(matchingEvidence[0].id);
        }
    }, [matchingEvidence, selectedEvidenceId]);

    useEffect(() => {
        if (!techPopupOpen || !techPopupEvidence) {
            return;
        }
        if (techPopupEvidence.id !== selectedEvidenceId) {
            setSelectedEvidenceId(techPopupEvidence.id);
        }
    }, [selectedEvidenceId, techPopupEvidence, techPopupOpen]);

    const raiseWorkOrder = useCallback(async (assigneeOverride?: string, escalationNote?: string, demoOverride = false) => {
        setWoMessage(null);
        if (!canWriteback && !demoOverride) {
            setWoMessage("Viewer mode — switch to Operator to raise work orders.");
            return false;
        }
        const deltaKwt = Math.round(scenario.energyDeltaKwt);
        const assignee = (assigneeOverride ?? woAssignee).trim() || "unassigned";
        const evidenceNote = selectedEvidence ? `evidence ${selectedEvidence.label}` : "evidence n/a";
        const noteBase = `${suggestedComponent} · ${evidenceNote} · plan curtail ${simCurtail}% / downtime ${simDowntime}t · projected ${deltaKwt.toLocaleString()} kW·t`;
        const note = escalationNote ? `${noteBase} · ${escalationNote}` : noteBase;
        const order: MaintenanceOrderRecord = {
            turbineId: selected.id,
            siteId: selected.siteId,
            component: suggestedComponent,
            priority: suggestedPriority,
            status: "Open",
            curtailPct: simCurtail,
            downtimeTicks: simDowntime,
            projectedDeltaKwt: deltaKwt,
            assignee,
            note: note.slice(0, 500),
            createdAt: new Date().toISOString(),
        };
        try {
            const saved = await saveMaintenanceOrder(order);
            const ref = saved.id ? ` (id ${saved.id.slice(0, 8)})` : "";
            setWoMessage(`${suggestedPriority} work order raised for ${selected.id} — ${suggestedComponent} · ${assignee}${ref}.`);
            setWoAssignee("");
            void loadOrders();
            return true;
        } catch {
            const fallback = JSON.parse(window.localStorage.getItem("wind-workorders") ?? "[]") as unknown[];
            fallback.push(order);
            window.localStorage.setItem("wind-workorders", JSON.stringify(fallback));
            setWoMessage(`Backend unreachable. Work order saved locally (${fallback.length}).`);
            return true;
        }
    }, [canWriteback, loadOrders, scenario.energyDeltaKwt, selected.id, selected.siteId, selectedEvidence, simCurtail, simDowntime, suggestedComponent, suggestedPriority, woAssignee]);

    const handleRaiseWorkOrder = useCallback(async () => {
        if (!canWriteback) {
            setOperatorRole("operator");
            setWoMessage("Demo override enabled: switched to Operator for dispatch.");
            await raiseWorkOrder(undefined, undefined, true);
            return;
        }
        await raiseWorkOrder();
    }, [canWriteback, raiseWorkOrder]);

    const handleDispatchResponder = useCallback(async (responder: { id: string; name: string }) => {
        setWoAssignee(responder.name);
        const demoOverride = !canWriteback;
        if (demoOverride) {
            setOperatorRole("operator");
            setWoMessage("Demo override enabled: switched to Operator for responder dispatch.");
        }
        const ok = await raiseWorkOrder(responder.name, undefined, demoOverride);
        if (ok) {
            setResponderLoad((prev) => ({ ...prev, [responder.id]: (prev[responder.id] ?? 0) + 1 }));
            setEscalationStage("none");
        }
    }, [canWriteback, raiseWorkOrder]);

    const handleEscalateManager = useCallback(async (demoOverride = false) => {
        const managerName = "Ops Duty Manager";
        const internalOverride = demoOverride || !canWriteback;
        if (internalOverride && !canWriteback) {
            setOperatorRole("operator");
            setWoMessage("Demo override enabled: switched to Operator for manager escalation.");
        }
        const ok = await raiseWorkOrder(managerName, `Escalation L1: below match threshold / SLA risk for ${selected.id}`, internalOverride);
        if (ok) {
            setEscalationStage("manager");
            setWoMessage((prev) => `${prev ?? ""} Escalated to ${managerName}.`.trim());
        }
    }, [canWriteback, raiseWorkOrder, selected.id, setWoMessage]);

    const handleEscalateRegional = useCallback(async (demoOverride = false) => {
        const regionalLead = "Regional Reliability Lead";
        const internalOverride = demoOverride || !canWriteback;
        if (internalOverride && !canWriteback) {
            setOperatorRole("operator");
            setWoMessage("Demo override enabled: switched to Operator for regional escalation.");
        }
        const ok = await raiseWorkOrder(regionalLead, `Escalation L2: unresolved after manager handoff for ${selected.id}`, internalOverride);
        if (ok) {
            setEscalationStage("regional");
            setWoMessage((prev) => `${prev ?? ""} Escalated to ${regionalLead}.`.trim());
        }
    }, [canWriteback, raiseWorkOrder, selected.id]);

    const handlePrimeDemoStory = useCallback(() => {
        const targetCurtail = suggestedPriority === "P1" ? 22 : suggestedPriority === "P2" ? 14 : 8;
        const targetDowntime = suggestedPriority === "P1" ? 6 : suggestedPriority === "P2" ? 4 : 2;
        setSimCurtail(targetCurtail);
        setSimDowntime(targetDowntime);
        if (simHorizon < 12) {
            setSimHorizon(12);
        }
        setResponderShiftFilter("all");
        setOnCallOnly(true);
        setEscalationStage("none");
        if (matchingEvidence[0]) {
            setSelectedEvidenceId(matchingEvidence[0].id);
        }
        const lead = suggestedResponders[0] ?? null;
        if (lead) {
            setWoAssignee(lead.name);
            setTechPopupResponderId(lead.id);
            setTechPopupOpen(true);
        }
        setWoMessage(`Demo story primed for ${selected.id}: ${suggestedComponent}, ${suggestedPriority}, ${lead ? lead.name : "no lead"}.`);
    }, [matchingEvidence, selected.id, simHorizon, suggestedComponent, suggestedPriority, suggestedResponders]);

    const handleAutoHealNow = useCallback(async () => {
        const lead = suggestedResponders[0] ?? null;
        if (!lead) {
            setWoMessage("AutoHeal: no responder available in current roster.");
            return false;
        }
        if (!canWriteback) {
            setOperatorRole("operator");
            setWoMessage("AutoHeal demo override: switched to Operator.");
        }
        if ((lead.score ?? 0) < escalationThreshold) {
            await handleEscalateManager(!canWriteback);
            return true;
        }
        await handleDispatchResponder(lead);
        return true;
    }, [canWriteback, escalationThreshold, handleDispatchResponder, handleEscalateManager, suggestedResponders]);

    // Close the loop: confirm resolution of the current open order (distinct from
    // dispatch). If nothing was dispatched yet, there is no loop to close, so we
    // escalate for review instead of silently doing nothing.
    const handleCloseLoop = useCallback(async () => {
        if (!selectedOpenOrder) {
            setWoMessage("Close the loop: no open order to resolve — escalating for review.");
            await handleEscalateManager(!canWriteback);
            return false;
        }
        if (!canWriteback) {
            setOperatorRole("operator");
            setWoMessage("Close the loop demo override: switched to Operator.");
        }
        const resolution: MaintenanceOrderRecord = {
            turbineId: selectedOpenOrder.turbineId,
            siteId: selectedOpenOrder.siteId,
            component: selectedOpenOrder.component,
            priority: selectedOpenOrder.priority,
            status: "Resolved",
            curtailPct: selectedOpenOrder.curtailPct ?? simCurtail,
            downtimeTicks: selectedOpenOrder.downtimeTicks ?? simDowntime,
            projectedDeltaKwt: selectedOpenOrder.projectedDeltaKwt ?? 0,
            assignee: selectedOpenOrder.assignee ?? "unassigned",
            note: `Resolution confirmed — recovery verified for ${selectedOpenOrder.turbineId}.`,
            createdAt: new Date().toISOString(),
        };
        try {
            await saveMaintenanceOrder(resolution);
            setEscalationStage("none");
            setWoMessage(`Loop closed — ${selectedOpenOrder.turbineId} order marked Resolved.`);
            void loadOrders();
            return true;
        } catch {
            setWoMessage("Close the loop: backend unreachable, resolution not persisted.");
            return false;
        }
    }, [canWriteback, handleEscalateManager, loadOrders, selectedOpenOrder, simCurtail, simDowntime]);

    const handleCallFieldSupport = useCallback(async () => {
        setWoMessage(`Field support contacted — on-site crew dispatched to ${selected.id} (${selected.siteName}).`);
        return handleCloseLoop();
    }, [handleCloseLoop, selected.id, selected.siteName]);

    const runAskRef = useRef<(override?: string) => Promise<void>>(async () => {});
    const missionReportRef = useRef<() => void>(() => {});

    // Visibly "click" a few graph nodes during the graph step: highlight the current
    // turbine, then two peers (same site when possible, else other turbines), then
    // restore the original selection so downstream steps act on the right turbine.
    const cycleGraphSelection = useCallback(async (dwellMs: number) => {
        const delay = (ms: number) => new Promise<void>((resolve) => window.setTimeout(resolve, ms));
        const originalId = selected.id;
        const others = turbines.filter((t) => t.id !== originalId);
        const sameSite = others.filter((t) => t.siteId === selected.siteId);
        const peers = (sameSite.length >= 2 ? sameSite : others).slice(0, 2);
        const cycleIds = [originalId, ...peers.map((t) => t.id), originalId];
        const stepMs = Math.max(1200, Math.floor(dwellMs / cycleIds.length));
        for (let i = 0; i < cycleIds.length; i += 1) {
            const id = cycleIds[i];
            setSelectedId(id);
            const t = turbines.find((x) => x.id === id);
            if (t) {
                setWoMessage(i === 0
                    ? `Graph: drilled into incident node ${id} (${t.status}) — components & devices expanded.`
                    : `Graph: tracing related node ${id} — same site ${t.siteName}.`);
            }
            await delay(stepMs);
        }
        setSelectedId(originalId);
        setWoMessage(`Graph: back on incident node ${originalId} — reviewing its component tree.`);
    }, [selected.id, selected.siteId, turbines]);

    const handleAutoRunDemo = useCallback(async () => {
        if (autoPlayRunning) {
            return;
        }
        setAutoPlayRunning(true);
        setDemoIntroOpen(false);
        // Close the demo control popover on Run all so it never overlaps the
        // walkthrough — the top narration banner carries the live progress instead.
        setDemoPanelOpen(false);
        const dwellMs = 10000;
        const preActionMs = 5000;
        const delay = (ms: number) => new Promise<void>((resolve) => window.setTimeout(resolve, ms));
        const logStep = (step: string, detail: string) =>
            setDemoRunLog((log) => [...log, { step, at: new Date().toISOString(), detail }]);
        try {
            // 1 — Frame the incident on the fleet map (reset any active filters).
            setDemoScriptStep("story");
            setDemoStepIndex(0);
            setDemoRunLog([{ step: "story", at: new Date().toISOString(), detail: "Framed the incident" }]);
            setSiteFilter("all");
            setStatusFilter("all");
            setGraphFilter("all");
            setView("map");
            handlePrimeDemoStory();
            // Priming opens the technician card; keep it closed so the guided
            // view-to-view journey (map → twin → graph) stays fully visible.
            setTechPopupOpen(false);
            await delay(dwellMs);
            // 2 — Locate: show the map first, then filter down to the affected site.
            setDemoScriptStep("locate");
            setDemoStepIndex(1);
            setView("map");
            setTechPopupOpen(false);
            await delay(preActionMs);
            setSiteFilter(selected.siteId);
            setWoMessage(`Fleet map filtered to ${selected.siteName} — focused on ${selected.id}.`);
            logStep("locate", `Filtered map to site ${selected.siteName} and focused ${selected.id}`);
            await delay(dwellMs - preActionMs);
            // 3 — Inspect the digital twin: overall view first, then click the rotor to
            // drill into its component/device content.
            setDemoScriptStep("twin");
            setDemoStepIndex(2);
            setView("twin");
            setDemoFocusPart(null);
            setFocusedTwinPart(null);
            setFocusedTwinDevice(null);
            setWoMessage(`Digital twin: overall view of ${selected.id}.`);
            await delay(preActionMs);
            setDemoFocusPart("rotor");
            setWoMessage(`Digital twin: clicked the rotor on ${selected.id} — reading blade & pitch signals.`);
            // The twin has the most to show (overall → rotor → device drill), so give it a
            // longer dwell than a standard page and split the post-action time evenly.
            const twinDwellMs = 16000;
            const twinRotorMs = Math.round((twinDwellMs - preActionMs) / 2);
            await delay(twinRotorMs);
            setFocusedTwinPart("rotor");
            setFocusedTwinDevice("rotor.pitch-control");
            setWoMessage("Digital twin: drilled into rotor · pitch control device content.");
            logStep("twin", "Overall view → clicked rotor → inspected pitch-control device");
            await delay(twinDwellMs - preActionMs - twinRotorMs);
            // 4 — Analyze the ontology graph: show it first, then filter/traverse.
            setDemoScriptStep("graph");
            setDemoStepIndex(3);
            setView("graph");
            logStep("graph", `Analyzed the ontology graph (filter: ${selected.status})`);
            await delay(preActionMs);
            setGraphFilter(selected.status === "alarm" ? "alarm" : selected.status === "warning" ? "warning" : "all");
            // Visibly click across a few graph nodes, then restore the incident turbine.
            await cycleGraphSelection(dwellMs - preActionMs);
            // 5 — Take action: show operations first, then launch the dispatch popup.
            setDemoScriptStep("dispatch");
            setDemoStepIndex(4);
            setView("operations");
            setTechPopupOpen(false);
            await delay(preActionMs);
            setTechPopupOpen(true);
            const dispatched = await handleAutoHealNow();
            if (!dispatched) {
                // No responder available — still raise a tracked order via the same path
                // the "Raise work order" button uses so an order lands in maintenanceOrders.
                await handleRaiseWorkOrder();
            }
            logStep("dispatch", "Opened dispatch popup and raised the work order");
            await delay(dwellMs - preActionMs);
            // 6 — Call field support, close the loop, and reset filters.
            setDemoScriptStep("support");
            setDemoStepIndex(5);
            setTechPopupOpen(false);
            setView("operations");
            const closed = await handleCallFieldSupport();
            setSiteFilter("all");
            setGraphFilter("all");
            logStep("support", closed ? "Field support called — loop closed" : "Field support called — escalated for review");
            await delay(dwellMs);
            // 7 — Ask Fabric IQ: click Ask and read the recommendation.
            setDemoScriptStep("ask");
            setDemoStepIndex(6);
            setTechPopupOpen(false);
            setView("ask");
            const askPrompt = `Which turbines are at highest risk right now, and what should we prioritize for ${selected.siteName}?`;
            setQuestion(askPrompt);
            setWoMessage("Fabric IQ: submitting the prioritization question…");
            await runAskRef.current(askPrompt);
            logStep("ask", "Asked Fabric IQ for prioritization");
            setWoMessage("Fabric IQ answered — visualizing the trend in Analytics next.");
            await delay(dwellMs);
            // 8 — Analytics: visualize the trends behind the answer, then open the report.
            setDemoScriptStep("analytics");
            setDemoStepIndex(7);
            setView("analytics");
            setWoMessage("Analytics: output, deltas and the power curve behind the recommendation.");
            logStep("analytics", "Reviewed performance analytics behind the answer");
            await delay(dwellMs);
            missionReportRef.current();
            logStep("analytics", "Opened the mission report");
            await delay(preActionMs);
            setWoMessage((prev) => `${prev ?? ""} Demo script executed.`.trim());
            setDemoRunCount((count) => count + 1);
        } finally {
            await delay(1500);
            setAutoPlayRunning(false);
            setDemoScriptStep("idle");
        }
    }, [autoPlayRunning, cycleGraphSelection, handleAutoHealNow, handleCallFieldSupport, handlePrimeDemoStory, handleRaiseWorkOrder, selected.id, selected.siteId, selected.siteName, selected.status]);

    const handleRunDispatchQualityCheck = useCallback(() => {
        const missing = dispatchQuality.checks.filter((c) => !c.ok).map((c) => c.label);
        if (missing.length === 0) {
            setWoMessage(`Dispatch Quality Tool: READY (${dispatchQuality.score}%).`);
            return;
        }
        setWoMessage(`Dispatch Quality Tool: MISSING -> ${missing.join(", ")} (${dispatchQuality.score}%).`);
    }, [dispatchQuality]);

    const demoScriptLead = techPopupResponder ?? primaryResponder ?? suggestedResponders[0] ?? null;
    const demoScriptSteps = useMemo<DemoScriptStep[]>(() => [
        {
            id: "story",
            label: "1. Frame incident",
            detail: "Prime the incident narrative and choose the lead technician.",
            action: () => {
                setDemoScriptStep("story");
                setView("map");
                handlePrimeDemoStory();
            },
        },
        {
            id: "locate",
            label: "2. Locate on map",
            detail: "Filter the fleet map to the affected site (field).",
            action: () => {
                setDemoScriptStep("locate");
                setView("map");
                setSiteFilter(selected.siteId);
                setWoMessage(`Fleet map filtered to ${selected.siteName} — focused on ${selected.id}.`);
            },
        },
        {
            id: "twin",
            label: "3. Digital twin",
            detail: "Open the twin, then click the rotor to drill into its content.",
            action: async () => {
                setDemoScriptStep("twin");
                setView("twin");
                setDemoFocusPart(null);
                setFocusedTwinPart(null);
                setFocusedTwinDevice(null);
                await new Promise<void>((resolve) => window.setTimeout(resolve, 2500));
                setDemoFocusPart("rotor");
                await new Promise<void>((resolve) => window.setTimeout(resolve, 2500));
                setFocusedTwinPart("rotor");
                setFocusedTwinDevice("rotor.pitch-control");
            },
        },
        {
            id: "graph",
            label: "4. Ontology graph",
            detail: "Filter the ontology graph to the turbine's severity.",
            action: async () => {
                setDemoScriptStep("graph");
                setGraphFilter(selected.status === "alarm" ? "alarm" : selected.status === "warning" ? "warning" : "all");
                setView("graph");
                // Visibly click across a few graph nodes, then restore the incident turbine.
                await cycleGraphSelection(8000);
            },
        },
        {
            id: "dispatch",
            label: "5. Dispatch lead",
            detail: "Open the dispatch popup and send the selected responder.",
            action: async () => {
                setDemoScriptStep("dispatch");
                setView("operations");
                setTechPopupOpen(true);
                if (!demoScriptLead) {
                    const ok = await handleAutoHealNow();
                    if (!ok) {
                        await handleRaiseWorkOrder();
                    }
                    return;
                }
                await handleDispatchResponder(demoScriptLead);
            },
        },
        {
            id: "support",
            label: "6. Field support",
            detail: "Call on-site field support and close the loop.",
            action: async () => {
                setDemoScriptStep("support");
                setView("operations");
                setTechPopupOpen(false);
                await handleCallFieldSupport();
            },
        },
        {
            id: "ask",
            label: "7. Ask Fabric IQ",
            detail: "Ask a prioritization question and read the recommendation.",
            action: async () => {
                setDemoScriptStep("ask");
                setTechPopupOpen(false);
                setView("ask");
                const prompt = `Which turbines are at highest risk right now, and what should we prioritize for ${selected.siteName}?`;
                setQuestion(prompt);
                await runAskRef.current(prompt);
            },
        },
        {
            id: "analytics",
            label: "8. Analytics & report",
            detail: "Visualize the trend in Analytics, then open the mission report.",
            action: async () => {
                setDemoScriptStep("analytics");
                setTechPopupOpen(false);
                setView("analytics");
                await new Promise<void>((resolve) => window.setTimeout(resolve, 1500));
                missionReportRef.current();
            },
        },
    ], [demoScriptLead, cycleGraphSelection, handleAutoHealNow, handleCallFieldSupport, handleDispatchResponder, handlePrimeDemoStory, handleRaiseWorkOrder, selected.siteName]);

    const handleStartDemoFromIntro = useCallback(() => {
        setDemoIntroOpen(false);
        void handleAutoRunDemo();
    }, [handleAutoRunDemo]);

    // Release the twin's controlled focus whenever we leave the twin step/view. While on
    // the twin step, the guided demo drives the focus imperatively (overall view first,
    // then a scripted rotor click and device drill-down), so we must not override it here.
    useEffect(() => {
        if (!(view === "twin" && demoScriptStep === "twin")) {
            setDemoFocusPart(null);
        }
    }, [view, demoScriptStep]);

    const runAsk = useCallback(async (override?: string, sourceOverride?: AskSource) => {
        setAskLoading(true);
        setAskError(null);
        try {
            const source = sourceOverride ?? askSource;
            const trimmed = (override ?? question).trim();
            if (!trimmed) {
                throw new Error("Please enter a question.");
            }
            const started = performance.now();

            const alarmsNow = turbines.filter((t) => t.status === "alarm").length;
            const warningsNow = turbines.filter((t) => t.status === "warning").length;
            const fleetKwNow = turbines.reduce((sum, t) => sum + t.powerKw, 0);
            const signature = `${turbines.length}:${alarmsNow}:${warningsNow}:${Math.round(fleetKwNow / 50)}:${selected.id}`;
            const cacheKey = `${normalizeAskQuestion(trimmed)}|${signature}`;
            const now = Date.now();
            const cached = askCacheRef.current.get(cacheKey);
            if (source === "auto" && (isLocalDemoMode() || !fabricIqUrl()) && cached && now - cached.at <= ASK_CACHE_TTL_MS) {
                const cachedResult = { ...cached.result, cacheHit: true };
                setAskResult(cachedResult);
                setAskConversation((prev) => [...prev, { question: trimmed, result: cachedResult }].slice(-ASK_HISTORY_MAX));
                setQuestion((current) => current.trim() === trimmed ? "" : current);
                setAskHistory((prev) => [{
                    at: new Date().toISOString(),
                    question: trimmed,
                    source: cachedResult.source,
                    transport: cachedResult.transport,
                    latencyMs: Math.max(0, Math.round(performance.now() - started)),
                    cacheHit: true,
                    fallbackReason: cachedResult.fallbackReason,
                }, ...prev].slice(0, ASK_HISTORY_MAX));
                return;
            }

            const topAlerts = [...turbines]
                .sort((a, b) => anomalyScore(b) - anomalyScore(a))
                .slice(0, 8)
                .map((t) => ({
                    id: t.id,
                    siteId: t.siteId,
                    status: t.status,
                    powerKw: t.powerKw,
                    nacelleTempC: t.nacelleTempC,
                    vibrationMmS: t.vibrationMmS,
                }));
            const topOutput = [...turbines]
                .sort((a, b) => b.powerKw - a.powerKw)
                .slice(0, 8)
                .map((t) => ({ id: t.id, siteId: t.siteId, powerKw: t.powerKw, windMs: t.windMs }));

            const result = await askFabricIQ(trimmed, {
                selectedTurbineId: selected.id,
                selectedSite: selected.siteName,
                fleet: {
                    turbines: turbines.length,
                    alarms: alarmsNow,
                    warnings: warningsNow,
                    totalMw: Number((fleetKwNow / 1000).toFixed(2)),
                },
                topAlerts,
                topOutput,
                telemetry: turbines.map((t) => ({
                    id: t.id,
                    siteId: t.siteId,
                    siteName: t.siteName,
                    powerKw: t.powerKw,
                    windMs: t.windMs,
                    nacelleTempC: t.nacelleTempC,
                    vibrationMmS: t.vibrationMmS,
                    status: t.status,
                })),
            }, { localOnly: isLocalDemoMode(), source });

            const storable = { ...result, cacheHit: false };
            if (source === "auto" && (isLocalDemoMode() || !fabricIqUrl())) askCacheRef.current.set(cacheKey, { at: now, result: storable });
            if (askCacheRef.current.size > 80) {
                const oldest = askCacheRef.current.keys().next().value as string | undefined;
                if (oldest) {
                    askCacheRef.current.delete(oldest);
                }
            }
            setAskResult(storable);
            setAskConversation((prev) => [...prev, { question: trimmed, result: storable }].slice(-ASK_HISTORY_MAX));
            setQuestion((current) => current.trim() === trimmed ? "" : current);
            setAskHistory((prev) => [{
                at: new Date().toISOString(),
                question: trimmed,
                source: storable.source,
                transport: storable.transport,
                latencyMs: Math.max(0, Math.round(performance.now() - started)),
                cacheHit: false,
                fallbackReason: storable.fallbackReason,
            }, ...prev].slice(0, ASK_HISTORY_MAX));
        } catch (err) {
            setAskError(err instanceof Error ? err.message : String(err));
        } finally {
            setAskLoading(false);
        }
    }, [askSource, question, selected.id, selected.siteName, turbines]);

    // Keep a stable ref to the latest runAsk so the guided demo (declared earlier)
    // can trigger a Fabric IQ query without a forward reference.
    useEffect(() => {
        runAskRef.current = (override) => runAsk(override, "auto");
    }, [runAsk]);

    const runAgentConnectionCheck = useCallback(async () => {
        setAgentCheckLoading(true);
        try {
            const result = await testDataAgentConnection({
                selectedTurbineId: selected.id,
                selectedSite: selected.siteName,
            });
            setAgentCheckResult(result);
            if (!result.ok) {
                setAskError(result.message);
            }
        } finally {
            setAgentCheckLoading(false);
        }
    }, [selected.id, selected.siteName]);

    const handleWriteback = useCallback(async () => {
        setWritebackMessage(null);
        if (!canWriteback) {
            setWritebackMessage("Viewer mode — switch to Operator to write dispatch actions.");
            return;
        }
        const parsed = Number(wbSetpoint);
        const setpointKw =
            wbSetpoint.trim() === "" || Number.isNaN(parsed) ? selected.powerKw : Math.max(0, Math.round(parsed));
        const composedNote = `[${wbAction}] setpoint=${setpointKw}kW forecast(${forecastHorizon}t)=${forecast}kW${
            wbNote.trim() ? ` · ${wbNote.trim()}` : ""
        }`.slice(0, 500);
        try {
            const saved = await saveDispatchNote({
                turbineId: selected.id,
                siteId: selected.siteId,
                status: selected.status,
                powerKw: setpointKw,
                note: composedNote,
                author: "operator",
                createdAt: new Date().toISOString(),
            });
            const ref = saved.id ? ` (id ${saved.id.slice(0, 8)})` : "";
            setWritebackMessage(
                `${wbAction} written: setpoint ${setpointKw.toLocaleString()} kW, forecast ${forecast.toLocaleString()} kW${ref}.`,
            );
            setWbNote("");
            void loadNotes();
        } catch {
            const fallback = JSON.parse(window.localStorage.getItem("wind-writeback-log") ?? "[]") as unknown[];
            fallback.push({
                turbineId: selected.id,
                siteId: selected.siteId,
                status: selected.status,
                powerKw: setpointKw,
                note: composedNote,
                createdAt: new Date().toISOString(),
            });
            window.localStorage.setItem("wind-writeback-log", JSON.stringify(fallback));
            setWritebackMessage(`Backend unreachable. Saved locally (${fallback.length} records).`);
        }
    }, [
        canWriteback,
        forecast,
        forecastHorizon,
        loadNotes,
        selected.id,
        selected.powerKw,
        selected.siteId,
        selected.status,
        wbAction,
        wbNote,
        wbSetpoint,
    ]);

    const fleetRatedMw = SITES.reduce((s, x) => s + x.turbineCount * x.capacityMw, 0);
    const capacityFactor = fleetRatedMw > 0 ? (fleetPower / 1000 / fleetRatedMw) * 100 : 0;
    const avgWind = visibleTurbines.length ? visibleTurbines.reduce((s, t) => s + t.windMs, 0) / visibleTurbines.length : 0;
    const avgTemp = visibleTurbines.length ? visibleTurbines.reduce((s, t) => s + t.nacelleTempC, 0) / visibleTurbines.length : 0;
    const outputBars = sitesSummary.map((s, i) => ({
        label: s.name,
        value: s.sitePowerMw,
        display: `${s.sitePowerMw.toFixed(2)} MW`,
        color: SITE_CHART_COLORS[i % SITE_CHART_COLORS.length],
    }));
    const topBars = topPerformers.map((t) => ({
        label: t.id,
        value: t.powerKw,
        display: `${t.powerKw.toLocaleString()} kW`,
        color: STATUS_TEXT_COLORS[t.status],
    }));
    const powerCurve = visibleTurbines.map((t) => ({
        x: t.windMs,
        y: t.powerKw,
        color: STATUS_TEXT_COLORS[t.status],
        label: `${t.id} · ${t.windMs} m/s · ${t.powerKw.toLocaleString()} kW · ${t.status}`,
    }));
    const curvePowerMax = Math.max(1000, ...powerCurve.map((p) => p.y));

    const selectedSite = sites.find((s) => s.id === selected.siteId);
    const relatedNotes = notes.filter((n) => n.turbineId === selected.id);

    const twinPartLayer = useMemo<TwinPartLayer | null>(() => {
        if (!focusedTwinPart) {
            return null;
        }
        switch (focusedTwinPart) {
            case "rotor": {
                const status = signalState("wind", selected.windMs);
                return {
                    key: "rotor",
                    title: "Rotor assembly",
                    property: SIGNAL_METADATA.wind.ontologyProperty,
                    value: `${selected.windMs.toFixed(1)} m/s`,
                    status,
                    note: `Wind-facing capture zone. Estimated blade tip speed ${(selected.windMs * 7.8).toFixed(1)} m/s based on current wind.`,
                };
            }
            case "nacelle": {
                const status = signalState("temp", selected.nacelleTempC);
                return {
                    key: "nacelle",
                    title: "Nacelle & generator",
                    property: SIGNAL_METADATA.temp.ontologyProperty,
                    value: `${selected.nacelleTempC.toFixed(1)} °C`,
                    status,
                    note: "Thermal envelope of generator and conversion hardware. Threshold driven by ontology Sensor bands.",
                };
            }
            case "drivetrain": {
                const status = signalState("vibration", selected.vibrationMmS);
                return {
                    key: "drivetrain",
                    title: "Drivetrain path",
                    property: SIGNAL_METADATA.vibration.ontologyProperty,
                    value: `${selected.vibrationMmS.toFixed(1)} mm/s`,
                    status,
                    note: "Mechanical stress channel (shaft, gearbox, coupling). Elevated values indicate wear or imbalance trends.",
                };
            }
            case "base": {
                const status: TurbineStatus = selected.status;
                return {
                    key: "base",
                    title: "Tower base / output",
                    property: SIGNAL_METADATA.power.ontologyProperty,
                    value: `${selected.powerKw.toLocaleString()} kW`,
                    status,
                    note: `${relatedNotes.length} dispatch note(s) linked to this turbine. Use this layer for ground-level operations and output checks.`,
                };
            }
            default:
                return null;
        }
    }, [focusedTwinPart, relatedNotes.length, selected.nacelleTempC, selected.powerKw, selected.status, selected.vibrationMmS, selected.windMs]);

    const twinDeviceDefinitions = useMemo(() => (focusedTwinPart ? twinDeviceGraph[focusedTwinPart] : []), [focusedTwinPart, twinDeviceGraph]);
    const twinDeviceLayer = useMemo(() => {
        if (!focusedTwinPart || !focusedTwinDevice) {
            return null;
        }
        const def = twinDeviceDefinitions.find((d) => d.key === focusedTwinDevice) ?? null;
        if (!def) {
            return null;
        }
        return {
            ...def,
            status: def.status(selected),
            value: def.value(selected),
        };
    }, [focusedTwinDevice, focusedTwinPart, selected, twinDeviceDefinitions]);

    const handleTwinDraftChange = useCallback((patch: Partial<TwinDeviceDraft>) => {
        setDeviceDraft((prev) => {
            if (!prev) {
                return prev;
            }
            return { ...prev, ...patch };
        });
        setDeviceDraftDirty(true);
    }, []);

    const handleTwinDraftReset = useCallback(() => {
        if (!focusedTwinPart || !focusedTwinDevice) {
            return;
        }
        const componentDevices = twinDeviceGraph[focusedTwinPart] ?? [];
        const node = componentDevices.find((d) => d.key === focusedTwinDevice);
        if (!node) {
            return;
        }
        const row = twinDeviceRows.find((r) => r.deviceKey === focusedTwinDevice);
        const sortOrder = row?.sortOrder ?? componentDevices.findIndex((d) => d.key === focusedTwinDevice);
        setDeviceDraft(draftFromDevice(node, sortOrder));
        setDeviceDraftDirty(false);
        setDeviceSaveMessage("Editor reset to persisted values.");
    }, [focusedTwinDevice, focusedTwinPart, twinDeviceGraph, twinDeviceRows]);

    const persistTwinRows = useCallback((rows: TurbineDeviceRecord[]) => {
        setTwinDeviceRows(rows);
        setTwinDeviceGraph(mergeTwinDeviceGraph(rows, TWIN_COMPONENT_DEVICES));
    }, []);

    const handleTwinDraftSave = useCallback(async () => {
        if (!focusedTwinPart || !focusedTwinDevice || !deviceDraft) {
            return;
        }
        const componentDevices = twinDeviceGraph[focusedTwinPart] ?? [];
        const node = componentDevices.find((d) => d.key === focusedTwinDevice);
        if (!node) {
            return;
        }
        const row = twinDeviceRows.find((r) => r.deviceKey === focusedTwinDevice);
        setDeviceSaveBusy(true);
        setDeviceSaveMessage(null);
        try {
            const normalized = normalizeDraft(deviceDraft, {
                zoom: node.zoom,
                sortOrder: row?.sortOrder ?? componentDevices.findIndex((d) => d.key === focusedTwinDevice),
                anchor: node.anchor,
                lookAt: node.lookAt,
                offset: node.offset,
            });
            const patch: Partial<Omit<TurbineDeviceRecord, "id" | "deviceKey">> = {
                label: normalized.label,
                property: normalized.property,
                unit: normalized.unit,
                note: normalized.note,
                zoom: normalized.zoom,
                sortOrder: normalized.sortOrder,
                anchorX: normalized.anchor[0],
                anchorY: normalized.anchor[1],
                anchorZ: normalized.anchor[2],
                lookAtX: normalized.lookAt[0],
                lookAtY: normalized.lookAt[1],
                lookAtZ: normalized.lookAt[2],
                offsetX: normalized.offset[0],
                offsetY: normalized.offset[1],
                offsetZ: normalized.offset[2],
            };
            await updateTurbineDevice({ id: row?.id, deviceKey: focusedTwinDevice }, patch);
            const rows = await listTurbineDevices();
            if (rows.length > 0) {
                persistTwinRows(rows);
            }
            setDeviceDraftDirty(false);
            setDeviceSaveMessage("Twin graph device saved to backend.");
        } catch {
            setDeviceSaveMessage("Unable to save to backend right now.");
        } finally {
            setDeviceSaveBusy(false);
        }
    }, [deviceDraft, focusedTwinDevice, focusedTwinPart, persistTwinRows, twinDeviceGraph, twinDeviceRows]);

    const handleTwinAddSibling = useCallback(async () => {
        if (!focusedTwinPart || !focusedTwinDevice) {
            return;
        }
        const base = twinDeviceDefinitions.find((d) => d.key === focusedTwinDevice);
        if (!base) {
            return;
        }
        const suffix = Math.floor(Date.now() / 1000).toString(36);
        const newKey = `${focusedTwinPart}.${suffix}`;
        const maxSort = twinDeviceRows.reduce((m, r) => Math.max(m, r.sortOrder), 0);
        setDeviceSaveBusy(true);
        setDeviceSaveMessage(null);
        try {
            await createTurbineDevice({
                deviceKey: newKey,
                component: focusedTwinPart,
                label: `${base.label} copy`,
                property: base.property,
                unit: base.unit,
                note: `${base.note} (new)`,
                anchorX: base.anchor[0],
                anchorY: base.anchor[1],
                anchorZ: base.anchor[2],
                lookAtX: base.lookAt[0],
                lookAtY: base.lookAt[1],
                lookAtZ: base.lookAt[2],
                offsetX: base.offset[0],
                offsetY: base.offset[1],
                offsetZ: base.offset[2],
                zoom: base.zoom,
                sortOrder: maxSort + 1,
            });
            const rows = await listTurbineDevices();
            if (rows.length > 0) {
                persistTwinRows(rows);
            }
            setDeviceSaveMessage("Sibling device created.");
        } catch {
            setDeviceSaveMessage("Unable to create sibling device.");
        } finally {
            setDeviceSaveBusy(false);
        }
    }, [focusedTwinDevice, focusedTwinPart, persistTwinRows, twinDeviceDefinitions, twinDeviceRows]);

    const handleTwinDeleteDevice = useCallback(async () => {
        if (!focusedTwinPart || !focusedTwinDevice) {
            return;
        }
        const componentCount = twinDeviceGraph[focusedTwinPart]?.length ?? 0;
        if (componentCount <= 1) {
            setDeviceSaveMessage("At least one child device must remain for this component.");
            return;
        }
        const row = twinDeviceRows.find((r) => r.deviceKey === focusedTwinDevice);
        setDeviceSaveBusy(true);
        setDeviceSaveMessage(null);
        try {
            await deleteTurbineDevice({ id: row?.id, deviceKey: focusedTwinDevice });
            const rows = await listTurbineDevices();
            if (rows.length > 0) {
                persistTwinRows(rows);
            }
            const nextDevice = (rows.find((r) => r.component === focusedTwinPart)?.deviceKey ?? null) as TwinDeviceKey | null;
            setFocusedTwinDevice(nextDevice);
            setDeviceSaveMessage("Device deleted from backend graph.");
        } catch {
            setDeviceSaveMessage("Unable to delete this device.");
        } finally {
            setDeviceSaveBusy(false);
        }
    }, [focusedTwinDevice, focusedTwinPart, persistTwinRows, twinDeviceGraph, twinDeviceRows]);

    const toolbar = (
        <div className="flex flex-wrap items-center gap-2 text-xs">
            <select
                value={siteFilter}
                onChange={(e) => setSiteFilter(e.target.value)}
                aria-label="Filter by site"
                className="rounded border border-border bg-card px-2 py-1"
            >
                <option value="all">All sites</option>
                {sites.map((s) => (
                    <option key={s.id} value={s.id}>{s.name}</option>
                ))}
            </select>

            <div role="group" aria-label="Filter by status" className="flex overflow-hidden rounded border border-border">
                {(["all", "healthy", "warning", "alarm"] as StatusFilter[]).map((s) => (
                    <button
                        key={s}
                        type="button"
                        onClick={() => setStatusFilter(s)}
                        aria-pressed={statusFilter === s}
                        className={`px-2 py-1 capitalize ${statusFilter === s ? "bg-primary text-white" : "bg-card text-muted-foreground"}`}
                    >
                        {s}
                    </button>
                ))}
            </div>

            <input
                value={search}
                onChange={(e) => setSearch(e.target.value)}
                onKeyDown={(e) => { if (e.key === "Enter") handleSearch(); }}
                placeholder="Find turbine…"
                aria-label="Find turbine by id"
                className="w-32 rounded border border-border bg-card px-2 py-1"
            />

            {(siteFilter !== "all" || statusFilter !== "all") && (
                <button
                    type="button"
                    onClick={() => { setSiteFilter("all"); setStatusFilter("all"); }}
                    className="rounded bg-primary px-2 py-1 text-white"
                >
                    Clear
                </button>
            )}
        </div>
    );

    const activeViewMeta = VIEW_META[view];
    const activeViewAura = view === "vision" || view === "report" || view === "powerbi"
        ? "transparent"
        : "radial-gradient(circle at 40% 50%, rgba(37, 138, 189, 0.14), transparent)";
    const mapFocusKey = `${selected.id}-${selected.status}-${selected.powerKw}`;
    const incidentMode = alarms >= 3 ? "critical" : alarms > 0 || warnings >= 4 ? "elevated" : "normal";
    const missionState = incidentMode === "critical" ? "Incident" : incidentMode === "elevated" ? "Watch" : "Nominal";

    const recommendedAction = useMemo(() => {
        if (selected.status === "alarm") {
            return `Raise ${suggestedPriority} work order on ${suggestedComponent} and dispatch immediately.`;
        }
        if (selectedForecast.etaToAlarmTicks != null && selectedForecast.etaToAlarmTicks <= 3) {
            return `Escalate to operations and pre-stage ${suggestedComponent} maintenance.`;
        }
        return "Monitor trend and keep the turbine in watch mode.";
    }, [selected.status, selectedForecast.etaToAlarmTicks, suggestedPriority, suggestedComponent]);

    const jurySnapshot = useMemo(() => {
        const eta = selectedForecast.etaToAlarmTicks != null ? `~${selectedForecast.etaToAlarmTicks} ticks` : "unknown";
        return [
            `# Wind Twin Jury Snapshot`,
            `- Generated: ${new Date().toISOString()}`,
            `- Mission state: ${missionState}`,
            `- Fleet output: ${(fleetPower / 1000).toFixed(2)} MW`,
            `- Health mix: Healthy ${healthy} | Warning ${warnings} | Alarm ${alarms}`,
            `- Focus turbine: ${selected.id} (${selected.siteName})`,
            `- Focus status: ${selected.status} | ${selected.powerKw.toLocaleString()} kW | ${selected.windMs} m/s`,
            `- Probable cause: ${suggestedComponent}`,
            `- ETA to alarm: ${eta}`,
            `- Recommended action: ${recommendedAction}`,
        ].join("\n");
    }, [alarms, fleetPower, healthy, missionState, recommendedAction, selected.id, selected.powerKw, selected.siteName, selected.status, selected.windMs, selectedForecast.etaToAlarmTicks, suggestedComponent, warnings]);

    const handleCopyJurySnapshot = useCallback(async () => {
        try {
            await navigator.clipboard.writeText(jurySnapshot);
            setWoMessage("Jury snapshot copied to clipboard.");
        } catch {
            const ta = document.createElement("textarea");
            ta.value = jurySnapshot;
            ta.setAttribute("readonly", "true");
            ta.style.position = "fixed";
            ta.style.opacity = "0";
            document.body.appendChild(ta);
            ta.select();
            document.execCommand("copy");
            document.body.removeChild(ta);
            setWoMessage("Jury snapshot copied (fallback).");
        }
    }, [jurySnapshot]);

    useEffect(() => {
        window.localStorage.setItem("wind-run-history", JSON.stringify(runHistory.slice(0, 10)));
    }, [runHistory]);

    useEffect(() => {
        if (!demoPanelOpen) {
            return;
        }
        const onKey = (e: KeyboardEvent) => {
            const target = e.target as HTMLElement | null;
            const typing = !!target && /^(INPUT|TEXTAREA|SELECT)$/.test(target.tagName);
            if (e.key === "Escape") {
                setDemoPanelOpen(false);
                return;
            }
            if (typing || autoPlayRunning) {
                return;
            }
            if (e.key === "ArrowLeft") {
                e.preventDefault();
                setDemoStepIndex((i) => Math.max(0, i - 1));
            } else if (e.key === "ArrowRight") {
                e.preventDefault();
                setDemoStepIndex((i) => Math.min(demoScriptSteps.length - 1, i + 1));
            } else if (e.key === "Enter") {
                e.preventDefault();
                void demoScriptSteps[demoStepIndex]?.action();
            }
        };
        window.addEventListener("keydown", onKey);
        return () => window.removeEventListener("keydown", onKey);
    }, [autoPlayRunning, demoPanelOpen, demoScriptSteps, demoStepIndex]);

    // When the demo panel opens, focus the most critical turbine so the guided story
    // always lands on a real incident. Only auto-switches away from a healthy turbine
    // and never overrides an in-flight run.
    const demoPanelPrevOpenRef = useRef(false);
    useEffect(() => {
        const justOpened = demoPanelOpen && !demoPanelPrevOpenRef.current;
        demoPanelPrevOpenRef.current = demoPanelOpen;
        if (!justOpened || autoPlayRunning) {
            return;
        }
        const worst = activeAlerts[0];
        if (worst && selected.status === "healthy" && worst.id !== selected.id) {
            setSelectedId(worst.id);
            setWoMessage(`Demo focus set to ${worst.id} (${worst.status}).`);
        }
    }, [activeAlerts, autoPlayRunning, demoPanelOpen, selected.id, selected.status]);

    const recordMissionRun = useCallback((report: MissionReport) => {
        setRunHistory((history) => pushMissionRun(history, report, 10));
    }, []);

    const autoPlayPrevRef = useRef(false);
    useEffect(() => {
        const finished = autoPlayPrevRef.current && !autoPlayRunning;
        autoPlayPrevRef.current = autoPlayRunning;
        if (!finished || demoRunLog.length === 0) {
            return;
        }
        const report = buildMissionReport({
            turbineId: selected.id,
            siteName: selected.siteName,
            component: suggestedComponent,
            priority: suggestedPriority,
            responder: primaryResponder?.name ?? null,
            dispatchQualityScore: dispatchQuality.score,
            challengeScore: missionChallenge.score,
            challengeVerdict: missionChallenge.verdict,
            events: demoRunLog,
            outcome: selectedOpenOrder ? `Open order (${selectedOpenOrder.priority})` : "No open order",
        });
        recordMissionRun(report);
    }, [autoPlayRunning, demoRunLog, dispatchQuality.score, missionChallenge.score, missionChallenge.verdict, primaryResponder, recordMissionRun, selected.id, selected.siteName, selectedOpenOrder, suggestedComponent, suggestedPriority]);

    const buildDemoReport = useCallback((): MissionReport => buildMissionReport({
        turbineId: selected.id,
        siteName: selected.siteName,
        component: suggestedComponent,
        priority: suggestedPriority,
        responder: primaryResponder?.name ?? null,
        dispatchQualityScore: dispatchQuality.score,
        challengeScore: missionChallenge.score,
        challengeVerdict: missionChallenge.verdict,
        events: demoRunLog.length > 0 ? demoRunLog : [{ step: "manual", at: new Date().toISOString(), detail: "No scripted run recorded yet" }],
        outcome: selectedOpenOrder ? `Open order (${selectedOpenOrder.priority})` : "No open order",
    }), [demoRunLog, dispatchQuality.score, missionChallenge.score, missionChallenge.verdict, primaryResponder, selected.id, selected.siteName, selectedOpenOrder, suggestedComponent, suggestedPriority]);

    // Open the mission report as a visible modal (the demo "goes to" the report after IQ).
    const handleOpenMissionReport = useCallback(() => {
        const report = buildDemoReport();
        recordMissionRun(report);
        setReportModal(report);
        setWoMessage(`Mission report ready (${report.stepCount} steps, ${(report.durationMs / 1000).toFixed(1)}s).`);
    }, [buildDemoReport, recordMissionRun]);

    const handleDownloadMissionReport = useCallback(() => {
        const report = buildDemoReport();
        recordMissionRun(report);
        const blob = new Blob([JSON.stringify(report, null, 2)], { type: "application/json" });
        const url = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = url;
        a.download = `mission-report-${selected.id}-${Date.now()}.json`;
        a.click();
        URL.revokeObjectURL(url);
        setWoMessage(`Mission report exported (${report.stepCount} steps, ${(report.durationMs / 1000).toFixed(1)}s).`);
    }, [buildDemoReport, recordMissionRun, selected.id]);

    // Keep a stable ref to the latest report opener so the guided demo (declared earlier)
    // can "go to" the report after the Ask IQ step without a forward reference.
    useEffect(() => {
        missionReportRef.current = handleOpenMissionReport;
    }, [handleOpenMissionReport]);

    return (
        <main className="wind-app-shell wow-surface relative flex h-full flex-col overflow-hidden bg-background text-foreground">
            <div className="pointer-events-none absolute -left-24 -top-28 h-72 w-72 rounded-full bg-primary/10 blur-3xl" />
            <div className="pointer-events-none absolute -bottom-24 right-[-5rem] h-80 w-80 rounded-full bg-primary/10 blur-3xl" />

            <header className="header-shell wow-header animate-rise relative z-40 flex flex-wrap items-center gap-3 border-b border-border bg-card px-3 py-3 backdrop-blur-sm sm:px-5">
                <div className="header-brand mr-2">
                    <p className="text-[11px] uppercase tracking-[0.2em] text-primary">Fabric Rayfin App</p>
                    <h1 className="header-title text-xl font-semibold leading-tight">Geo Wind Twin Command Center</h1>
                    <div className="mt-0.5 flex flex-wrap items-center gap-2 text-[10px]">
                        <span className={`rounded-full px-2 py-0.5 font-semibold ${missionState === "Incident" ? "bg-rose-100 text-wind-alarm" : missionState === "Watch" ? "bg-amber-100 text-wind-warning" : "bg-emerald-100 text-wind-healthy"}`}>
                            {missionState}
                        </span>
                        <span className="header-context text-muted-foreground">{activeViewMeta.title}</span>
                    </div>
                </div>

                <div className="view-spotlight header-spotlight tile-uniform hidden min-w-[320px] rounded-xl border border-border bg-card px-4 py-3 lg:block">
                    <p className="text-[10px] uppercase tracking-[0.18em] text-muted-foreground">Now Viewing</p>
                    <p className="text-base font-semibold text-foreground">{activeViewMeta.title}</p>
                    <p className="text-xs text-muted-foreground">{activeViewMeta.subtitle}</p>
                </div>

                <div className="header-kpi-grid flex flex-wrap items-center gap-2">
                    <KpiPill label="Fleet" value={`${(fleetPower / 1000).toFixed(2)} MW`} color="var(--wind-blue)" />
                    <KpiPill label="Alarm" value={String(alarms)} color={STATUS_TEXT_COLORS.alarm} />
                    <KpiPill label="Capacity" value={`${capacityFactor.toFixed(0)}%`} color={STATUS_TEXT_COLORS.healthy} />
                    <div className="metric-wow tile-uniform kpi-tile rounded-lg border border-border bg-card px-3 py-2">
                        <p className="tile-label text-[10px] uppercase tracking-wide text-muted-foreground">Health Mix</p>
                        <p className="tile-value text-base font-semibold leading-tight">
                            <span style={{ color: STATUS_TEXT_COLORS.healthy }}>H {healthy}</span>
                            <span className="text-muted-foreground"> · </span>
                            <span style={{ color: STATUS_TEXT_COLORS.warning }}>W {warnings}</span>
                            <span className="text-muted-foreground"> · </span>
                            <span className="text-foreground">T {visibleTurbines.length}/{turbines.length}</span>
                        </p>
                    </div>
                </div>

                <div className="header-controls ml-auto flex w-full flex-wrap items-center justify-end gap-2 text-xs text-muted-foreground sm:w-auto">
                    <div className="relative">
                        <button
                            type="button"
                            onClick={() => setDemoPanelOpen((v) => !v)}
                            className={`flex items-center gap-1.5 rounded border px-2.5 py-1.5 font-semibold ${demoPanelOpen || autoPlayRunning ? "border-primary bg-primary text-white" : "border-input bg-card text-primary hover:bg-accent"}`}
                            aria-expanded={demoPanelOpen}
                            aria-haspopup="dialog"
                            title="Guided demo script"
                        >
                            <span>▶ Demo</span>
                            {autoPlayRunning && <span className="h-1.5 w-1.5 animate-pulse rounded-full bg-cyan-300" />}
                        </button>
                        {demoPanelOpen && (
                            <>
                                <button type="button" aria-label="Close demo panel" onClick={() => setDemoPanelOpen(false)} className="fixed inset-0 z-[190] cursor-default" />
                                <div role="dialog" aria-modal="true" aria-label="Guided demo script" className="absolute right-0 top-[calc(100%+0.5rem)] z-[200] flex max-w-[92vw] flex-wrap items-center gap-2 rounded-2xl border border-border bg-card px-2 py-1.5 text-foreground shadow-[0_12px_40px_rgba(18,50,75,0.18)]">
                                    <span className="pl-1 text-[10px] font-semibold uppercase tracking-wide text-primary">Demo</span>
                                    <button
                                        type="button"
                                        onClick={() => setDemoStepIndex((i) => Math.max(0, i - 1))}
                                        disabled={autoPlayRunning || demoStepIndex === 0}
                                        className="rounded-full border border-input bg-card px-2 py-0.5 text-xs text-foreground hover:bg-accent disabled:cursor-not-allowed disabled:opacity-40"
                                        aria-label="Previous step"
                                        title="Previous step (←)"
                                    >
                                        ◀
                                    </button>
                                    <span className="whitespace-nowrap text-[11px] text-foreground">
                                        <span className="text-primary">{demoStepIndex + 1}/{demoScriptSteps.length}</span>{" "}
                                        <span className="font-semibold">{demoScriptSteps[demoStepIndex]?.label.replace(/^\d+\.\s*/, "")}</span>
                                    </span>
                                    <button
                                        type="button"
                                        onClick={() => setDemoStepIndex((i) => Math.min(demoScriptSteps.length - 1, i + 1))}
                                        disabled={autoPlayRunning || demoStepIndex >= demoScriptSteps.length - 1}
                                        className="rounded-full border border-input bg-card px-2 py-0.5 text-xs text-foreground hover:bg-accent disabled:cursor-not-allowed disabled:opacity-40"
                                        aria-label="Next step"
                                        title="Next step (→)"
                                    >
                                        ▶
                                    </button>
                                    <span className="mx-0.5 h-4 w-px bg-border" />
                                    <button
                                        type="button"
                                        onClick={() => void demoScriptSteps[demoStepIndex]?.action()}
                                        disabled={autoPlayRunning}
                                        title="Run current step (Enter)"
                                        className="rounded-full border border-input bg-secondary px-2.5 py-0.5 text-[11px] font-medium text-primary hover:bg-accent disabled:cursor-not-allowed disabled:opacity-60"
                                    >
                                        Run step
                                    </button>
                                    <button
                                        type="button"
                                        onClick={() => void handleAutoRunDemo()}
                                        disabled={autoPlayRunning}
                                        className="rounded-full bg-primary px-3 py-0.5 text-[11px] font-semibold text-white hover:bg-primary/90 disabled:cursor-not-allowed disabled:opacity-60"
                                    >
                                        {autoPlayRunning ? "Running…" : "Run all"}
                                    </button>
                                    <button type="button" onClick={() => setDemoPanelOpen(false)} className="rounded-full px-1.5 text-muted-foreground hover:bg-accent hover:text-foreground" aria-label="Close demo panel">✕</button>
                                </div>
                            </>
                        )}
                    </div>
                    <div className="hidden text-right sm:block">
                        <div>{new Date().toLocaleTimeString()}</div>
                    </div>
                </div>
            </header>

            {demoIntroOpen && (
                <div className="fixed inset-0 z-[210] flex items-center justify-center bg-black/60 p-4" onClick={() => setDemoIntroOpen(false)}>
                    <div role="dialog" aria-modal="true" aria-label="Guided demo introduction" className="w-full max-w-md rounded-2xl border border-cyan-500/40 bg-card p-5 text-foreground shadow-[0_24px_70px_rgba(0,0,0,0.7)]" onClick={(e) => e.stopPropagation()}>
                        <div className="flex items-start justify-between gap-3">
                            <div>
                                <p className="text-[11px] uppercase tracking-[0.18em] text-primary">Guided Demo</p>
                                <h2 className="mt-0.5 text-lg font-semibold text-foreground">Incident triage & dispatch walkthrough</h2>
                            </div>
                            <button type="button" onClick={() => setDemoIntroOpen(false)} className="rounded p-1 text-muted-foreground hover:bg-accent hover:text-foreground" aria-label="Close intro">✕</button>
                        </div>

                        <div className="mt-3 rounded-lg border border-border bg-card p-3 text-xs text-muted-foreground">
                            <p>We will walk through four scripted steps on the most critical turbine:</p>
                            <ol className="mt-2 space-y-1">
                                {demoScriptSteps.map((step, i) => (
                                    <li key={step.id} className="flex gap-2">
                                        <span className="text-primary">{i + 1}.</span>
                                        <span><span className="font-medium text-foreground">{step.label.replace(/^\d+\.\s*/, "")}</span> — {step.detail}</span>
                                    </li>
                                ))}
                            </ol>
                        </div>

                        <div className="mt-3 grid grid-cols-3 gap-2 text-[11px]">
                            <div className="rounded bg-card px-2 py-1.5"><p className="text-muted-foreground">Turbine</p><p className="font-semibold text-foreground">{selected.id}</p></div>
                            <div className="rounded bg-card px-2 py-1.5"><p className="text-muted-foreground">Cause</p><p className="font-semibold text-primary">{suggestedComponent}</p></div>
                            <div className="rounded bg-card px-2 py-1.5"><p className="text-muted-foreground">Priority</p><p className="font-semibold text-wind-warning">{suggestedPriority}</p></div>
                        </div>
                        {primaryResponder && <p className="mt-2 text-[11px] text-muted-foreground">Lead technician: <span className="font-medium text-foreground">{primaryResponder.name}</span> · {primaryResponder.role}</p>}

                        <div className="mt-4 flex gap-2">
                            <button type="button" onClick={() => setDemoIntroOpen(false)} className="flex-1 rounded border border-input bg-secondary px-3 py-2 text-sm font-medium text-foreground hover:border-slate-400">Cancel</button>
                            <button type="button" onClick={handleStartDemoFromIntro} className="flex-1 rounded bg-primary px-3 py-2 text-sm font-semibold text-white hover:bg-primary/90">Start demo</button>
                        </div>
                    </div>
                </div>
            )}

            {demoScriptStep !== "idle" && (() => {
                const narration = demoNarration(demoScriptStep);
                return (
                    <div className="pointer-events-none fixed inset-x-0 top-2 z-[210] flex justify-center px-4">
                        <div role="status" aria-live="polite" className="pointer-events-auto w-full max-w-[760px] rounded-xl border border-cyan-500/50 bg-card/95 px-5 py-3.5 shadow-[0_18px_50px_rgba(0,0,0,0.6)] backdrop-blur-md">
                            <div className="flex items-center justify-between gap-2">
                                <span className="rounded-full bg-cyan-500/20 px-2 py-0.5 text-[10px] font-semibold uppercase tracking-wide text-primary">
                                    Demo narration · Step {narration.index} of {narration.total}
                                </span>
                                <div className="flex items-center gap-2">
                                    {autoPlayRunning && <span className="text-[10px] text-primary/80">Auto-playing</span>}
                                    {!autoPlayRunning && (
                                        <button type="button" onClick={() => setDemoScriptStep("idle")} className="rounded px-1 text-muted-foreground hover:bg-accent hover:text-foreground" aria-label="Dismiss narration">✕</button>
                                    )}
                                </div>
                            </div>
                            <p className="mt-1.5 text-base font-semibold text-foreground">{narration.title}</p>
                            <p className="mt-0.5 text-sm leading-5 text-muted-foreground">{narration.caption}</p>
                            {(narration.focus || narration.action) && (
                                <div className="mt-2 flex flex-col gap-1.5 rounded-lg border border-cyan-500/20 bg-muted px-2.5 py-2 text-xs sm:flex-row sm:items-start sm:gap-4">
                                    {narration.focus && (
                                        <span className="flex flex-1 items-start gap-1.5 text-foreground"><span aria-hidden="true">👁</span><span><span className="font-semibold text-primary">See:</span> {narration.focus}</span></span>
                                    )}
                                    {narration.action && (
                                        <span className="flex flex-1 items-start gap-1.5 text-foreground"><span aria-hidden="true">🖱</span><span><span className="font-semibold text-primary">Action:</span> {narration.action}</span></span>
                                    )}
                                </div>
                            )}
                            <div className="mt-2 flex flex-wrap items-center gap-1.5 text-[10px]">
                                <span className="rounded bg-secondary px-1.5 py-0.5 font-semibold text-primary">{selected.id}</span>
                                <span className="rounded bg-secondary px-1.5 py-0.5 text-muted-foreground">{suggestedComponent}</span>
                                <span className={`rounded px-1.5 py-0.5 font-semibold ${suggestedPriority === "P1" ? "bg-rose-100 text-wind-alarm" : suggestedPriority === "P2" ? "bg-amber-100 text-wind-warning" : "bg-emerald-100 text-wind-healthy"}`}>{suggestedPriority}</span>
                                {primaryResponder && <span className="rounded bg-secondary px-1.5 py-0.5 text-muted-foreground">Lead: {primaryResponder.name}</span>}
                            </div>
                            <div className="mt-2 flex gap-1">
                                {Array.from({ length: narration.total }).map((_, i) => (
                                    <span key={i} className={`h-1 flex-1 rounded-full ${i < narration.index ? "bg-cyan-400" : "bg-primary"}`} />
                                ))}
                            </div>
                        </div>
                    </div>
                );
            })()}

            {incidentMode !== "normal" && (
                <div className={`incident-banner px-4 py-2 text-xs ${incidentMode === "critical" ? "incident-critical" : "incident-elevated"}`}>
                    <div className="mx-auto flex max-w-[1600px] items-center justify-between gap-3">
                        <p>
                            {incidentMode === "critical"
                                ? `Incident mode active: ${alarms} alarms in scope. Focus on immediate triage and dispatch.`
                                : `Watch mode active: ${warnings} warnings in scope. Escalation trend detected.`}
                        </p>
                        <button type="button" onClick={() => setView("alerts")} className={`rounded px-2 py-1 text-[11px] font-semibold text-white ${incidentMode === "critical" ? "bg-wind-alarm hover:bg-wind-alarm/90" : "bg-wind-warning hover:bg-wind-warning/90"}`}>
                            Open Triage
                        </button>
                    </div>
                </div>
            )}

            <div className="flex min-h-0 flex-1 flex-col md:flex-row">
                <NavRail view={view} onChange={setView} badges={{ alerts: unackedAlerts.length }} />

                <section key={view} className={`view-stage relative min-h-0 min-w-0 flex-1 animate-rise ${view === "vision" || view === "report" || view === "powerbi" ? "overflow-auto" : ""}`} style={{ animationDelay: "80ms" }}>
                    <div className="pointer-events-none absolute left-3 right-3 top-2 z-0 h-24 rounded-2xl blur-2xl" style={{ background: activeViewAura }} />
                    {view !== "vision" && view !== "report" && <div className="view-spotlight mx-4 mt-3 rounded-xl border border-border bg-card px-3 py-2 lg:hidden">
                        <p className="text-[10px] uppercase tracking-[0.18em] text-muted-foreground/90">Now Viewing</p>
                        <p className="text-sm font-semibold text-foreground">{activeViewMeta.title}</p>
                        <p className="text-[11px] text-muted-foreground/90">{activeViewMeta.subtitle}</p>
                    </div>}

                    {view === "vision" && <WindVision readings={turbines} fromFabric={Boolean(liveView)} onNavigate={setView} />}
                    {view === "report" && <WindFleetReport readings={turbines} fromFabric={Boolean(liveView)}
                        onInspect={(id) => { setSelectedId(id); setView("twin"); }} />}
                    {view === "powerbi" && <PowerBIReport />}

                    {view === "map" && (
                        <div className="relative h-full min-h-[420px] md:min-h-[520px]">
                            <SceneErrorBoundary label="Fleet map">
                                <WindFarmScene turbines={turbines} sites={sites} selectedId={selected.id} dimmedIds={dimmedIds} paused={!live} onSelect={openTurbine} />
                            </SceneErrorBoundary>

                            <div className="absolute left-2 right-2 top-2 rounded-lg border border-border bg-card/95 p-2 backdrop-blur sm:left-3 sm:right-auto sm:max-w-[78%] lg:right-[350px] lg:max-w-[calc(100%-366px)]">
                                {toolbar}
                            </div>

                            <div key={mapFocusKey} className="mission-panel absolute right-3 top-3 hidden w-[330px] rounded-xl border border-cyan-400/30 bg-card/95 p-3 backdrop-blur-md lg:block">
                                <div className="flex items-center justify-between">
                                    <p className="text-[10px] uppercase tracking-[0.16em] text-primary/90">Mission Panel</p>
                                    <span className={`rounded-full px-2 py-0.5 text-[10px] font-semibold ${isLiveTelemetryConfigured() ? "bg-emerald-100 text-wind-healthy" : "bg-amber-100 text-wind-warning"}`}>
                                        {isLiveTelemetryConfigured() ? "LIVE" : "SIM"}
                                    </span>
                                </div>
                                <div className="mt-2 flex gap-1 rounded-lg border border-border bg-secondary p-1">
                                    {(["overview", "risk", "actions"] as const).map((tab) => (
                                        <button
                                            key={tab}
                                            type="button"
                                            onClick={() => setMissionTab(tab)}
                                            className={`mission-tab-btn flex-1 rounded px-2 py-1.5 text-xs font-medium capitalize ${missionTab === tab ? "bg-primary text-white" : "text-muted-foreground hover:bg-accent/70"}`}
                                        >
                                            {tab}
                                        </button>
                                    ))}
                                </div>

                                {missionTab === "overview" && (
                                    <div className="mt-2 space-y-2">
                                        <div>
                                            <p className="text-sm font-semibold text-foreground">{selected.id}</p>
                                            <p className="text-xs text-muted-foreground">{selected.siteName}</p>
                                            <p className="text-xs" style={{ color: STATUS_TEXT_COLORS[selected.status] }}>
                                                {selected.status} · {selected.powerKw.toLocaleString()} kW · {selected.windMs} m/s
                                            </p>
                                        </div>
                                        <Sparkline values={powerHistory} color={STATUS_TEXT_COLORS[selected.status]} forecast={fc} />
                                        <div className="grid grid-cols-3 gap-2 text-[11px]">
                                            <div className="mission-mini-tile rounded px-2 py-1.5"><p className="tile-label text-muted-foreground">Fleet</p><p className="tile-value font-semibold text-primary">{(fleetPower / 1000).toFixed(1)} MW</p></div>
                                            <div className="mission-mini-tile rounded px-2 py-1.5"><p className="tile-label text-muted-foreground">Capacity</p><p className="tile-value font-semibold text-wind-healthy">{capacityFactor.toFixed(0)}%</p></div>
                                            <div className="mission-mini-tile rounded px-2 py-1.5"><p className="tile-label text-muted-foreground">Alarms</p><p className="tile-value font-semibold text-wind-alarm">{alarms}</p></div>
                                        </div>
                                    </div>
                                )}

                                {missionTab === "risk" && (
                                    <div className="mt-2 space-y-2 text-xs">
                                        <div className="mission-mini-tile rounded px-2 py-1.5 text-muted-foreground">Unacknowledged alerts: <span className="font-semibold text-wind-alarm">{unackedAlerts.length}</span></div>
                                        <div className="mission-mini-tile rounded px-2 py-1.5 text-muted-foreground">Watchlist leader: <span className="font-semibold text-wind-warning">{anomalyWatch[0]?.t.id ?? "—"}</span></div>
                                        <div className="mission-mini-tile rounded px-2 py-1.5 text-muted-foreground">Top site output: <span className="font-semibold text-primary">{siteSummaries[0]?.name ?? "—"}</span></div>
                                        <div className="mission-mini-tile mission-story-tile rounded border border-cyan-500/30 px-2 py-1.5 text-[11px]">
                                            <p className="uppercase tracking-wide text-primary">Storyboard</p>
                                            <p className="mt-1 text-foreground">Cause probable: <span className="font-semibold text-primary">{suggestedComponent}</span></p>
                                            <p className="text-muted-foreground">ETA alarm: <span className="font-semibold text-wind-warning">{selectedForecast.etaToAlarmTicks != null ? `~${selectedForecast.etaToAlarmTicks} ticks` : "unknown"}</span></p>
                                            <p className="text-muted-foreground">Action: <span className="font-semibold text-wind-healthy">{recommendedAction}</span></p>
                                        </div>
                                        <div className="h-1.5 rounded bg-accent">
                                            <div className="h-1.5 rounded bg-gradient-to-r from-cyan-400 to-emerald-300" style={{ width: `${Math.min(100, Math.max(0, capacityFactor))}%` }} />
                                        </div>
                                    </div>
                                )}

                                {missionTab === "actions" && (
                                    <div className="mt-2 space-y-2 text-xs">
                                        <div className="mission-mini-tile rounded border border-cyan-500/25 px-2 py-1.5">
                                            <p className="uppercase tracking-wide text-primary">Challenge score</p>
                                            <div className="mt-1 flex items-center justify-between">
                                                <span className="text-xl font-semibold text-foreground">{missionChallenge.score}%</span>
                                                <span
                                                    className={`rounded-full px-2 py-0.5 text-[10px] font-semibold ${missionChallenge.verdict === "ready" ? "bg-emerald-100 text-wind-healthy" : missionChallenge.verdict === "watch" ? "bg-amber-100 text-wind-warning" : "bg-rose-100 text-wind-alarm"}`}
                                                >
                                                    {missionChallenge.verdict.toUpperCase()}
                                                </span>
                                            </div>
                                            <div className="mt-1 h-1.5 rounded bg-accent">
                                                <div className="h-1.5 rounded bg-gradient-to-r from-cyan-400 to-emerald-300" style={{ width: `${missionChallenge.score}%` }} />
                                            </div>
                                        </div>

                                        <div className="mission-action-grid grid grid-cols-2 gap-2">
                                            <button type="button" onClick={() => void handleAutoHealNow()} className="mission-action-btn mission-action-success rounded px-2 py-1.5 text-xs font-medium">Dispatch Lead</button>
                                            <button type="button" onClick={() => void handleEscalateManager()} className="mission-action-btn mission-action-danger rounded px-2 py-1.5 text-xs font-medium">Escalate L1</button>
                                            <button type="button" onClick={() => setView("operations")} className="mission-action-btn mission-action-primary rounded px-2 py-1.5 text-xs font-medium">Operations</button>
                                            <button type="button" onClick={() => setView("ask")} className="mission-action-btn mission-action-outline rounded px-2 py-1.5 text-xs font-medium">Ask Fabric IQ</button>
                                        </div>

                                        <div className="grid grid-cols-2 gap-2">
                                            <button type="button" onClick={() => void handleCopyJurySnapshot()} className="rounded border border-border bg-secondary px-2 py-1.5 text-[11px] text-muted-foreground hover:border-cyan-500/60 hover:text-foreground">Copy Snapshot</button>
                                            <button type="button" onClick={handleDownloadMissionReport} className="rounded border border-border bg-secondary px-2 py-1.5 text-[11px] text-muted-foreground hover:border-cyan-500/60 hover:text-foreground">Export Report</button>
                                        </div>

                                        {runHistory.length > 0 && (
                                            <div className="rounded border border-border bg-secondary p-2">
                                                <div className="flex items-center justify-between">
                                                    <p className="text-[10px] font-semibold uppercase tracking-wide text-primary/90">Run history</p>
                                                    <button type="button" onClick={() => setRunHistory([])} className="text-[10px] text-muted-foreground hover:text-foreground">Clear</button>
                                                </div>
                                                <ul className="mt-1 space-y-1">
                                                    {runHistory.slice(0, 5).map((r) => {
                                                        const s = summarizeMissionRun(r);
                                                        return (
                                                            <li key={s.id}>
                                                                <button
                                                                    type="button"
                                                                    onClick={() => { setSelectedId(r.turbineId); setView("operations"); setWoMessage(`Replay ${r.turbineId}: ${r.component} · challenge ${r.challengeScore}% (${r.challengeVerdict}) · ${s.durationSec}s · ${r.stepCount} steps.`); }}
                                                                    className="w-full rounded border border-border bg-secondary px-2 py-1 text-left text-[11px] hover:border-cyan-500 hover:bg-accent"
                                                                >
                                                                    <div className="flex items-center justify-between gap-2">
                                                                        <span className="truncate font-medium text-foreground">{s.turbineId}</span>
                                                                        <span className={s.challengeVerdict === "ready" ? "text-wind-healthy" : s.challengeVerdict === "watch" ? "text-wind-warning" : "text-wind-alarm"}>{s.challengeScore}%</span>
                                                                    </div>
                                                                    <div className="flex items-center justify-between text-[9px] text-muted-foreground">
                                                                        <span>{new Date(s.at).toLocaleTimeString()}</span>
                                                                        <span>{s.component} · {s.durationSec}s</span>
                                                                    </div>
                                                                </button>
                                                            </li>
                                                        );
                                                    })}
                                                </ul>
                                            </div>
                                        )}
                                    </div>
                                )}
                            </div>

                            <div className="absolute bottom-3 left-3 hidden rounded-lg border border-border bg-card/95 px-3 py-1.5 text-xs text-muted-foreground sm:block">
                                Click any turbine to open its live detail popup · drag to pan · scroll or use ＋ / － to zoom.
                            </div>
                        </div>
                    )}

                    {view === "twin" && (
                        <div className="h-full overflow-y-auto p-4">
                            <div className="grid grid-cols-1 gap-3 xl:grid-cols-3">
                                <div className="flex flex-col gap-3 xl:col-span-2">
                                    <div className="flex flex-wrap items-center gap-2">
                                        <span className="text-xs uppercase tracking-wide text-muted-foreground">Inspecting</span>
                                        <select
                                            value={selectedId}
                                            onChange={(e) => setSelectedId(e.target.value)}
                                            className="rounded border border-border bg-card px-2 py-1 text-sm"
                                        >
                                            {turbines.map((t) => (
                                                <option key={t.id} value={t.id}>{t.id} — {t.siteName}</option>
                                            ))}
                                        </select>
                                        <button
                                            type="button"
                                            onClick={() => { const i = turbines.findIndex((t) => t.id === selectedId); setSelectedId(turbines[(i - 1 + turbines.length) % turbines.length].id); }}
                                            className="rounded bg-primary px-2 py-1 text-xs text-white hover:bg-primary/90"
                                        >
                                            ‹ Prev
                                        </button>
                                        <button
                                            type="button"
                                            onClick={() => { const i = turbines.findIndex((t) => t.id === selectedId); setSelectedId(turbines[(i + 1) % turbines.length].id); }}
                                            className="rounded bg-primary px-2 py-1 text-xs text-white hover:bg-primary/90"
                                        >
                                            Next ›
                                        </button>
                                        <span
                                            className="ml-auto inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-xs font-medium"
                                            style={{ backgroundColor: `${STATUS_COLORS[selected.status]}22`, color: STATUS_TEXT_COLORS[selected.status] }}
                                        >
                                            ● {selected.status.toUpperCase()}
                                        </span>
                                    </div>

                                    <div className="relative h-[480px] overflow-hidden rounded-xl border border-border bg-[#051020]">
                                        <SceneErrorBoundary label="Digital twin">
                                            <TurbineTwinScene turbine={selected} paused={!live} focusPart={demoFocusPart} onPartFocusChange={setFocusedTwinPart} onDeviceFocusChange={setFocusedTwinDevice} deviceGraph={twinDeviceGraph} />
                                        </SceneErrorBoundary>
                                        <div className="absolute left-3 top-3 rounded-lg border border-border bg-card/95 px-3 py-2 backdrop-blur">
                                            <p className="text-sm font-semibold">{selected.id}</p>
                                            <p className="text-xs text-muted-foreground">{selected.siteName} · {selected.latitude.toFixed(2)}, {selected.longitude.toFixed(2)}</p>
                                        </div>
                                    </div>
                                </div>

                                <div className="space-y-3">
                                    <Panel title="Ontology entity">
                                        <dl className="space-y-1 text-sm text-muted-foreground">
                                            <div className="flex justify-between"><dt className="text-muted-foreground">Entity type</dt><dd className="text-primary">WindTurbine</dd></div>
                                            <div className="flex justify-between"><dt className="text-muted-foreground">Instance</dt><dd>{selected.id}</dd></div>
                                            <div className="flex justify-between"><dt className="text-muted-foreground">belongsTo → WindSite</dt><dd>{selected.siteName}</dd></div>
                                            <div className="flex justify-between"><dt className="text-muted-foreground">Country</dt><dd>{selectedSite?.country ?? "—"}</dd></div>
                                            <div className="flex justify-between"><dt className="text-muted-foreground">Coordinates</dt><dd>{selected.latitude.toFixed(3)}, {selected.longitude.toFixed(3)}</dd></div>
                                            <div className="flex justify-between"><dt className="text-muted-foreground">Rated capacity</dt><dd>{selectedSite ? `${selectedSite.capacityMw} MW` : "—"}</dd></div>
                                        </dl>
                                    </Panel>

                                    <Panel title="Selected component graph">
                                        {!focusedTwinPart || !twinPartLayer ? (
                                            <p className="text-xs text-muted-foreground">Click a component in the 3D twin to expand its child devices.</p>
                                        ) : (
                                            <div className="space-y-3 text-sm text-muted-foreground">
                                                <div className="flex items-center justify-between">
                                                    <span className="font-medium text-foreground">{twinPartLayer.title}</span>
                                                    <span className="rounded-full px-2 py-0.5 text-xs font-medium" style={{ backgroundColor: `${STATUS_COLORS[twinPartLayer.status]}22`, color: STATUS_TEXT_COLORS[twinPartLayer.status] }}>
                                                        {twinPartLayer.status.toUpperCase()}
                                                    </span>
                                                </div>

                                                <div className="rounded border border-border bg-secondary p-2 text-xs">
                                                    <div className="flex justify-between gap-2"><span className="text-muted-foreground">Ontology property</span><span className="text-primary">{twinPartLayer.property}</span></div>
                                                    <div className="mt-1 flex justify-between gap-2"><span className="text-muted-foreground">Current value</span><span style={{ color: STATUS_TEXT_COLORS[twinPartLayer.status] }}>{twinPartLayer.value}</span></div>
                                                </div>
                                                <p className="text-xs text-muted-foreground">{twinPartLayer.note}</p>

                                                <div className="rounded border border-border bg-muted p-2">
                                                    <p className="mb-2 text-[11px] uppercase tracking-wide text-muted-foreground">Child devices</p>
                                                    <div className="flex flex-wrap gap-2">
                                                        {twinDeviceDefinitions.map((device) => {
                                                            const selectedDevice = focusedTwinDevice === device.key;
                                                            const status = device.status(selected);
                                                            return (
                                                                <button
                                                                    key={device.key}
                                                                    type="button"
                                                                    onClick={() => setFocusedTwinDevice(device.key)}
                                                                    className={`rounded border px-2 py-1 text-left text-xs transition ${selectedDevice ? "border-cyan-400 bg-cyan-500/15 text-primary" : "border-border bg-secondary text-muted-foreground hover:border-slate-500"}`}
                                                                >
                                                                    <div className="flex items-center gap-1.5">
                                                                        <span className="h-1.5 w-1.5 rounded-full" style={{ backgroundColor: STATUS_COLORS[status] }} />
                                                                        <span className="font-medium">{device.label}</span>
                                                                    </div>
                                                                    <div className="mt-0.5 text-[11px] text-muted-foreground">{device.property}</div>
                                                                </button>
                                                            );
                                                        })}
                                                    </div>
                                                </div>

                                                {twinDeviceLayer ? (
                                                    <div className="rounded border border-border bg-secondary p-2 text-xs">
                                                        <div className="flex items-center justify-between gap-2">
                                                            <span className="font-medium text-foreground">{twinDeviceLayer.label}</span>
                                                            <span className="rounded-full px-2 py-0.5 font-medium" style={{ backgroundColor: `${STATUS_COLORS[twinDeviceLayer.status]}22`, color: STATUS_TEXT_COLORS[twinDeviceLayer.status] }}>
                                                                {twinDeviceLayer.status.toUpperCase()}
                                                            </span>
                                                        </div>
                                                        <div className="mt-2 flex justify-between gap-2"><span className="text-muted-foreground">Property</span><span className="text-primary">{twinDeviceLayer.property}</span></div>
                                                        <div className="mt-1 flex justify-between gap-2"><span className="text-muted-foreground">Value</span><span style={{ color: STATUS_TEXT_COLORS[twinDeviceLayer.status] }}>{twinDeviceLayer.value} {twinDeviceLayer.unit}</span></div>
                                                        <p className="mt-2 text-muted-foreground">{twinDeviceLayer.note}</p>
                                                    </div>
                                                ) : (
                                                    <p className="text-xs text-muted-foreground">Click a child device above or in the twin scene for a second-level graph focus.</p>
                                                )}
                                            </div>
                                        )}
                                    </Panel>

                                    <Panel
                                        title="Twin graph admin"
                                        action={
                                            <span className="text-[10px] text-muted-foreground">
                                                {deviceSaveBusy ? "saving…" : "backend editor"}
                                            </span>
                                        }
                                    >
                                        {!focusedTwinDevice || !deviceDraft ? (
                                            <p className="text-xs text-muted-foreground">Select a child device to edit graph metadata.</p>
                                        ) : (
                                            <div className="space-y-2 text-xs">
                                                <div className="grid grid-cols-2 gap-2">
                                                    <label className="space-y-1">
                                                        <span className="text-muted-foreground">Label</span>
                                                        <input value={deviceDraft.label} onChange={(e) => handleTwinDraftChange({ label: e.target.value })} className="w-full rounded border border-border bg-card px-2 py-1 text-foreground" />
                                                    </label>
                                                    <label className="space-y-1">
                                                        <span className="text-muted-foreground">Property</span>
                                                        <input value={deviceDraft.property} onChange={(e) => handleTwinDraftChange({ property: e.target.value })} className="w-full rounded border border-border bg-card px-2 py-1 text-foreground" />
                                                    </label>
                                                </div>
                                                <div className="flex flex-wrap gap-2">
                                                    <button type="button" onClick={() => void handleTwinDraftSave()} disabled={deviceSaveBusy || !deviceDraftDirty} className="rounded bg-primary px-3 py-1 font-medium text-white disabled:cursor-not-allowed disabled:opacity-50">Save</button>
                                                    <button type="button" onClick={handleTwinDraftReset} disabled={deviceSaveBusy || !deviceDraftDirty} className="rounded bg-primary px-3 py-1 text-white disabled:cursor-not-allowed disabled:opacity-50">Reset</button>
                                                </div>
                                                {deviceSaveMessage && <p className="text-[11px] text-primary">{deviceSaveMessage}</p>}
                                                <details className="wow-disclosure">
                                                    <summary>Advanced metadata</summary>
                                                    <div className="wow-disclosure-body space-y-2">
                                                        <div className="grid grid-cols-3 gap-2">
                                                            <label className="space-y-1">
                                                                <span className="text-muted-foreground">Unit</span>
                                                                <input value={deviceDraft.unit} onChange={(e) => handleTwinDraftChange({ unit: e.target.value })} className="w-full rounded border border-border bg-card px-2 py-1 text-foreground" />
                                                            </label>
                                                            <label className="space-y-1">
                                                                <span className="text-muted-foreground">Zoom</span>
                                                                <input value={deviceDraft.zoom} onChange={(e) => handleTwinDraftChange({ zoom: e.target.value })} className="w-full rounded border border-border bg-card px-2 py-1 text-foreground" />
                                                            </label>
                                                            <label className="space-y-1">
                                                                <span className="text-muted-foreground">Sort</span>
                                                                <input value={deviceDraft.sortOrder} onChange={(e) => handleTwinDraftChange({ sortOrder: e.target.value })} className="w-full rounded border border-border bg-card px-2 py-1 text-foreground" />
                                                            </label>
                                                        </div>
                                                        <label className="space-y-1">
                                                            <span className="text-muted-foreground">Anchor (x,y,z)</span>
                                                            <input value={deviceDraft.anchor} onChange={(e) => handleTwinDraftChange({ anchor: e.target.value })} className="w-full rounded border border-border bg-card px-2 py-1 text-foreground" />
                                                        </label>
                                                        <label className="space-y-1">
                                                            <span className="text-muted-foreground">LookAt (x,y,z)</span>
                                                            <input value={deviceDraft.lookAt} onChange={(e) => handleTwinDraftChange({ lookAt: e.target.value })} className="w-full rounded border border-border bg-card px-2 py-1 text-foreground" />
                                                        </label>
                                                        <label className="space-y-1">
                                                            <span className="text-muted-foreground">Offset (x,y,z)</span>
                                                            <input value={deviceDraft.offset} onChange={(e) => handleTwinDraftChange({ offset: e.target.value })} className="w-full rounded border border-border bg-card px-2 py-1 text-foreground" />
                                                        </label>
                                                        <label className="space-y-1">
                                                            <span className="text-muted-foreground">Note</span>
                                                            <textarea value={deviceDraft.note} onChange={(e) => handleTwinDraftChange({ note: e.target.value })} rows={2} className="w-full rounded border border-border bg-card px-2 py-1 text-foreground" />
                                                        </label>
                                                        <div className="flex flex-wrap gap-2 pt-1">
                                                            <button type="button" onClick={() => void handleTwinAddSibling()} disabled={deviceSaveBusy} className="rounded bg-primary px-2 py-1 text-white disabled:cursor-not-allowed disabled:opacity-50">Add sibling</button>
                                                            <button type="button" onClick={() => void handleTwinDeleteDevice()} disabled={deviceSaveBusy} className="rounded bg-wind-alarm px-2 py-1 text-white disabled:cursor-not-allowed disabled:opacity-50">Delete</button>
                                                        </div>
                                                    </div>
                                                </details>
                                            </div>
                                        )}
                                    </Panel>

                                    <Panel title="Live signals (timeseries)">
                                        <div className="mb-2">
                                            <p className="text-xs text-muted-foreground">Active power</p>
                                            <Sparkline values={powerHistory} color={STATUS_TEXT_COLORS[selected.status]} />
                                            <p className="mt-0.5 text-right text-xs text-primary">{selected.powerKw.toLocaleString()} kW</p>
                                        </div>
                                        <div className="space-y-2">
                                            <Meter label="Wind speed" value={selected.windMs} unit="m/s" max={25} warn={SIGNAL_METADATA.wind.warn} alarm={SIGNAL_METADATA.wind.alarm} property={SIGNAL_METADATA.wind.ontologyProperty} />
                                            <Meter label="Nacelle temp" value={selected.nacelleTempC} unit="°C" max={95} warn={SIGNAL_METADATA.temp.warn} alarm={SIGNAL_METADATA.temp.alarm} property={SIGNAL_METADATA.temp.ontologyProperty} />
                                            <Meter label="Vibration" value={selected.vibrationMmS} unit="mm/s" max={10} warn={SIGNAL_METADATA.vibration.warn} alarm={SIGNAL_METADATA.vibration.alarm} property={SIGNAL_METADATA.vibration.ontologyProperty} />
                                        </div>
                                        <p className="mt-2 text-[10px] leading-tight text-muted-foreground">
                                            Bands sourced from the ontology Sensor thresholds{thresholdsPublished != null ? ` · published to Fabric (${thresholdsPublished})` : ""}. Hover a meter for its property &amp; limits.
                                        </p>
                                    </Panel>

                                    <Panel
                                        title="Related dispatch notes"
                                        action={
                                            <button type="button" onClick={loadNotes} className="text-xs text-wind-healthy hover:text-wind-healthy" title="Refresh from backend">
                                                {notesLoading ? "…" : "↻"}
                                            </button>
                                        }
                                    >
                                        {relatedNotes.length === 0 ? (
                                            <p className="text-xs text-muted-foreground">No notes linked to this turbine yet.</p>
                                        ) : (
                                            <ul className="space-y-1 text-xs">
                                                {relatedNotes.map((n) => (
                                                    <li key={n.id ?? `${n.turbineId}-${n.createdAt}`} className="rounded bg-secondary px-2 py-1">
                                                        <span style={{ color: STATUS_TEXT_COLORS[n.status as TurbineStatus] ?? "var(--wind-muted)" }}>
                                                            {n.status} · {n.powerKw.toLocaleString()} kW
                                                        </span>
                                                        {n.note && <p className="mt-0.5 truncate text-[11px] text-muted-foreground" title={n.note}>{n.note}</p>}
                                                    </li>
                                                ))}
                                            </ul>
                                        )}
                                        <button type="button" onClick={() => setView("operations")} className="mt-2 w-full rounded bg-wind-healthy px-3 py-1.5 text-xs font-medium text-white hover:bg-wind-healthy/90">Dispatch / writeback →</button>
                                    </Panel>
                                </div>
                            </div>
                        </div>
                    )}

                    {view === "alerts" && (
                        <div className="h-full overflow-y-auto p-4">
                            <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
                                <Panel
                                    title={`Active alarms & warnings (${unackedAlerts.length}/${activeAlerts.length})`}
                                    action={
                                        <button type="button" onClick={() => setShowAcked((v) => !v)} className="text-xs text-primary hover:text-primary">
                                            {showAcked ? "Hide acknowledged" : "Show acknowledged"}
                                        </button>
                                    }
                                >
                                    {(showAcked ? activeAlerts : unackedAlerts).length === 0 ? (
                                        <p className="text-xs text-muted-foreground">No active alerts to show.</p>
                                    ) : (
                                        <ul className="space-y-2">
                                            {(showAcked ? activeAlerts : unackedAlerts).map((t) => (
                                                <li key={t.id} className="rounded-md border border-border bg-secondary px-3 py-2">
                                                    <div className="flex items-center justify-between">
                                                        <div>
                                                            <span className="font-medium text-foreground">{t.id}</span>
                                                            <span className="ml-2 text-xs text-muted-foreground">{t.siteName}</span>
                                                        </div>
                                                        <span
                                                            className="rounded-full px-2 py-0.5 text-[11px] font-medium"
                                                            style={{ backgroundColor: `${STATUS_COLORS[t.status]}22`, color: STATUS_TEXT_COLORS[t.status] }}
                                                        >
                                                            {t.status.toUpperCase()}
                                                        </span>
                                                    </div>
                                                    <div className="mt-1 flex flex-wrap gap-x-4 gap-y-0.5 text-[11px] text-muted-foreground">
                                                        <span>Temp <span style={{ color: STATUS_TEXT_COLORS[signalState("temp", t.nacelleTempC)] }}>{t.nacelleTempC} C</span></span>
                                                        <span>Vib <span style={{ color: STATUS_TEXT_COLORS[signalState("vibration", t.vibrationMmS)] }}>{t.vibrationMmS} mm/s</span></span>
                                                        <span>Power {t.powerKw.toLocaleString()} kW</span>
                                                    </div>
                                                    <div className="mt-2 flex gap-2">
                                                        <button type="button" onClick={() => { setSelectedId(t.id); setView("twin"); }} className="rounded bg-primary px-2 py-1 text-xs text-white hover:bg-primary/90">Inspect</button>
                                                        {ackLog[t.id] ? (
                                                            <span className="rounded bg-emerald-100 px-2 py-1 text-xs text-wind-healthy">✓ Ack {new Date(ackLog[t.id].at).toLocaleTimeString()} · {ackLog[t.id].by}</span>
                                                        ) : (
                                                            <button type="button" onClick={() => void acknowledgeAlert(t)} disabled={!canWriteback} className="rounded bg-wind-healthy px-2 py-1 text-xs text-white hover:bg-wind-healthy/90 disabled:cursor-not-allowed disabled:opacity-50">{canWriteback ? "Acknowledge" : "Operator only"}</button>
                                                        )}
                                                    </div>
                                                </li>
                                            ))}
                                        </ul>
                                    )}
                                    {ackMessage && <p className="mt-2 text-xs text-wind-healthy">{ackMessage}</p>}
                                    <p className="mt-2 text-[11px] text-muted-foreground">Auto-logged {autoLogCount} alarm onset{autoLogCount === 1 ? "" : "s"} to dispatch notes this session.{isTeamsAlertConfigured() ? " · Teams alerts on" : ""}</p>
                                </Panel>

                                <Panel title="Anomaly watch (predictive)">
                                    <p className="mb-2 text-[11px] text-muted-foreground">Turbines trending toward thresholds, ranked by anomaly score with a slope-based escalation trend and ETA to alarm.</p>
                                    <ul className="space-y-2">
                                        {anomalyWatch.map((a) => (
                                            <li key={a.t.id}>
                                                <div className="flex justify-between text-xs">
                                                    <button type="button" onClick={() => { setSelectedId(a.t.id); setView("twin"); }} className="text-foreground hover:text-primary">{a.t.id} · {a.t.siteName}</button>
                                                    <span className="flex items-center gap-2">
                                                        <span className={a.forecast.direction === "rising" ? "text-wind-warning" : a.forecast.direction === "falling" ? "text-wind-healthy" : "text-muted-foreground"}>
                                                            {a.forecast.direction === "rising" ? "↑" : a.forecast.direction === "falling" ? "↓" : "→"}
                                                            {a.forecast.etaToAlarmTicks != null && ` ~${a.forecast.etaToAlarmTicks}t`}
                                                        </span>
                                                        <span className="text-muted-foreground">{Math.round(a.score * 100)}%</span>
                                                    </span>
                                                </div>
                                                <div className="mt-1 h-2 rounded bg-accent">
                                                    <div
                                                        className="h-2 rounded"
                                                        style={{ width: `${a.score * 100}%`, background: a.score > 0.75 ? STATUS_COLORS.alarm : a.score > 0.5 ? STATUS_COLORS.warning : STATUS_COLORS.healthy }}
                                                    />
                                                </div>
                                            </li>
                                        ))}
                                    </ul>
                                </Panel>
                            </div>
                        </div>
                    )}

                    {view === "graph" && (
                        <div className="h-full overflow-hidden p-4">
                            <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
                                <p className="text-xs uppercase tracking-wide text-muted-foreground">Ontology relationships · Fleet → Site → Turbine → Signal</p>
                                <div className="flex items-center gap-2 text-xs">
                                    <div className="flex overflow-hidden rounded border border-border">
                                        {(["all", "healthy", "warning", "alarm"] as StatusFilter[]).map((s) => (
                                            <button key={s} type="button" onClick={() => setGraphFilter(s)} className={`px-2 py-1 capitalize ${graphFilter === s ? "bg-primary text-white" : "bg-card text-muted-foreground"}`}>{s}</button>
                                        ))}
                                    </div>
                                    <button type="button" onClick={() => setGraphNonce((n) => n + 1)} className="rounded bg-primary px-2 py-1 text-white hover:bg-primary/90">Reset view</button>
                                </div>
                            </div>
                            <div className="relative h-[calc(100%-2rem)] rounded-xl border border-border bg-card">
                                <RelationshipGraph key={graphNonce} turbines={turbines} sites={sites} selectedId={selected.id} statusFilter={graphFilter} onSelect={(id) => setSelectedId(id)} />
                                <div className="pointer-events-none absolute right-3 top-2 rounded-md border border-border bg-card/95 px-2.5 py-2 text-[11px] text-muted-foreground backdrop-blur-sm">
                                    <p className="mb-1 font-medium text-muted-foreground">Node types</p>
                                    <div className="flex items-center gap-1.5"><span className="inline-block h-2.5 w-2.5 rounded-full border-2 border-input bg-primary" /> Fleet</div>
                                    <div className="flex items-center gap-1.5"><span className="inline-block h-2.5 w-2.5 rounded-full border-2 border-primary bg-secondary" /> Site</div>
                                    <div className="flex items-center gap-1.5"><span className="inline-block h-2.5 w-2.5 rounded-full bg-wind-healthy" /> Turbine</div>
                                    <div className="mt-1 flex items-center gap-1.5"><span className="inline-block h-0 w-3 border-t border-dashed border-slate-400" /> Signal (emits)</div>
                                    <p className="mt-1.5 text-muted-foreground">healthy · <span className="text-wind-warning">warn</span> · <span className="text-wind-alarm">alarm</span></p>
                                    <p className="mt-1 max-w-[160px] text-[10px] leading-tight text-muted-foreground">Bands from ontology Sensor thresholds — hover a signal for its property &amp; limits.</p>
                                </div>
                                <div className="pointer-events-none absolute bottom-2 left-3 text-[11px] text-muted-foreground">Scroll to zoom · drag to pan · click a turbine to drill into its signals</div>
                            </div>
                        </div>
                    )}

                    {view === "analytics" && (
                        <div className="h-full overflow-y-auto p-4">
                            <div className="mb-3">{toolbar}</div>
                            <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
                                <MetricCard label="Fleet output" value={`${(fleetPower / 1000).toFixed(2)} MW`} sub={`${visibleTurbines.length} turbines online`} />
                                <MetricCard label="Capacity factor" value={`${capacityFactor.toFixed(0)}%`} sub={`of ${fleetRatedMw.toFixed(0)} MW rated`} accent="text-wind-healthy" />
                                <MetricCard label="Avg wind" value={`${avgWind.toFixed(1)} m/s`} sub="across visible fleet" />
                                <MetricCard label="Avg nacelle temp" value={`${avgTemp.toFixed(1)} °C`} sub="thermal load" accent="text-wind-warning" />
                            </div>

                            <div className="mt-3 grid grid-cols-1 gap-3 lg:grid-cols-3">
                                <Panel title="Output share by site"><DonutChart items={outputBars} unit="MW" /></Panel>
                                <Panel title="Fleet health">
                                    <HealthBar healthy={healthy} warning={warnings} alarm={alarms} />
                                    <div className="mt-3 flex flex-wrap gap-4 text-xs">
                                        <span style={{ color: STATUS_TEXT_COLORS.healthy }}>● Healthy {healthy}</span>
                                        <span style={{ color: STATUS_TEXT_COLORS.warning }}>● Warning {warnings}</span>
                                        <span style={{ color: STATUS_TEXT_COLORS.alarm }}>● Alarm {alarms}</span>
                                    </div>
                                </Panel>
                                <Panel title="Top performers"><BarList items={topBars} /></Panel>
                            </div>

                            <div className="mt-3">
                                <Panel
                                    title="Power curve · wind vs output"
                                    action={
                                        <div className="flex flex-wrap gap-3 text-[10px]">
                                            <span style={{ color: STATUS_TEXT_COLORS.healthy }}>● Healthy</span>
                                            <span style={{ color: STATUS_TEXT_COLORS.warning }}>● Warning</span>
                                            <span style={{ color: STATUS_TEXT_COLORS.alarm }}>● Alarm</span>
                                        </div>
                                    }
                                >
                                    <ScatterPlot points={powerCurve} xLabel="Wind speed (m/s)" yLabel="Power (kW)" xMax={20} yMax={curvePowerMax} />
                                    <p className="mt-1 text-[10px] leading-tight text-muted-foreground">
                                        Each dot is a visible turbine. Points hugging the upper-right convert wind to power efficiently; low-output dots at high wind are underperformers worth inspecting.
                                    </p>
                                </Panel>
                            </div>
                        </div>
                    )}

                    {view === "sites" && (
                        <div className="h-full overflow-y-auto p-4">
                            <div className="mb-3">{toolbar}</div>
                            <div className="grid grid-cols-1 gap-3 lg:grid-cols-2 2xl:grid-cols-3">
                                {siteSummaries.map((s) => {
                                    const local = turbines.filter((t) => t.siteId === s.id);
                                    return (
                                        <Panel
                                            key={s.id}
                                            title={s.name}
                                            action={
                                                <span className="flex gap-1.5 text-[10px]">
                                                    {s.alarms > 0 && <span className="rounded-full bg-wind-alarm px-1.5 font-semibold text-white">{s.alarms} alarm</span>}
                                                    {s.warnings > 0 && <span className="rounded-full bg-amber-500/80 px-1.5 font-semibold text-black">{s.warnings} warn</span>}
                                                </span>
                                            }
                                        >
                                            <div className="grid grid-cols-3 gap-2">
                                                <MetricCard label="Output" value={`${(s.totalKw / 1000).toFixed(2)} MW`} sub={`${s.turbineCount} turbines`} />
                                                <MetricCard label="Capacity" value={`${s.capacityFactor.toFixed(0)}%`} sub={`of ${s.ratedMw.toFixed(0)} MW`} accent="text-wind-healthy" />
                                                <MetricCard label="Avg wind" value={`${s.avgWindMs.toFixed(1)} m/s`} sub={`temp ${s.avgNacelleTempC.toFixed(0)}°C`} accent="text-wind-warning" />
                                            </div>
                                            <div className="mt-2">
                                                <HealthBar healthy={s.healthy} warning={s.warnings} alarm={s.alarms} />
                                            </div>
                                            <ul className="mt-2 max-h-44 space-y-1 overflow-y-auto pr-1">
                                                {local.map((t) => (
                                                    <li key={t.id}>
                                                        <button type="button" onClick={() => { setSelectedId(t.id); setView("twin"); }} className="flex w-full items-center justify-between rounded bg-secondary px-2 py-1 text-left text-xs hover:bg-accent">
                                                            <span className="flex items-center gap-2">
                                                                <span className="inline-block h-2 w-2 rounded-full" style={{ background: STATUS_COLORS[t.status] }} />
                                                                <span className="text-foreground">{t.id}</span>
                                                            </span>
                                                            <span className="text-muted-foreground">{t.powerKw.toLocaleString()} kW · {t.windMs} m/s</span>
                                                        </button>
                                                    </li>
                                                ))}
                                                {local.length === 0 && <li className="text-xs text-muted-foreground">No turbines at this site.</li>}
                                            </ul>
                                        </Panel>
                                    );
                                })}
                            </div>
                        </div>
                    )}

                    {view === "operations" && (
                        <div className="ops-wow h-full overflow-y-auto p-4">
                            <div className="mx-auto max-w-[1400px] space-y-4">
                                {/* 1 — Hero strip: selected turbine at a glance */}
                                <section className="ops-section ops-hero relative overflow-hidden rounded-2xl border border-cyan-500/25 bg-card p-4 shadow-[0_12px_30px_rgba(18,50,75,0.1)]">
                                    <div className="pointer-events-none absolute inset-0 bg-[radial-gradient(circle_at_12%_-40%,rgba(6,182,212,0.30),transparent_55%),radial-gradient(circle_at_95%_140%,rgba(16,185,129,0.20),transparent_50%)]" />
                                    <div className="relative flex flex-col gap-4 lg:flex-row lg:items-center lg:justify-between">
                                        <div className="min-w-0">
                                            <p className="text-[11px] font-semibold uppercase tracking-[0.22em] text-primary">Work Order Command</p>
                                            <div className="mt-1 flex flex-wrap items-center gap-2.5">
                                                <h2 className="text-2xl font-bold leading-tight text-foreground">{selected.id}</h2>
                                                <span
                                                    className="inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-[11px] font-semibold"
                                                    style={{ color: STATUS_TEXT_COLORS[selected.status], borderColor: `${STATUS_COLORS[selected.status]}66`, backgroundColor: `${STATUS_COLORS[selected.status]}1a` }}
                                                >
                                                    <span className="h-1.5 w-1.5 rounded-full" style={{ backgroundColor: STATUS_COLORS[selected.status] }} />
                                                    {selected.status}
                                                </span>
                                            </div>
                                            <p className="mt-0.5 text-sm text-muted-foreground">{selected.siteName}</p>
                                        </div>
                                        <div className="grid grid-cols-2 gap-2 sm:grid-cols-4 lg:min-w-[520px]">
                                            <div className="ops-kpi rounded-xl border border-border bg-secondary/70 px-3 py-2">
                                                <p className="text-[10px] uppercase tracking-wide text-muted-foreground">Power</p>
                                                <p className="text-lg font-semibold text-foreground">{selected.powerKw.toLocaleString()}<span className="text-xs text-muted-foreground"> kW</span></p>
                                            </div>
                                            <div className="ops-kpi rounded-xl border border-border bg-secondary/70 px-3 py-2">
                                                <p className="text-[10px] uppercase tracking-wide text-muted-foreground">Wind</p>
                                                <p className="text-lg font-semibold text-foreground">{selected.windMs}<span className="text-xs text-muted-foreground"> m/s</span></p>
                                            </div>
                                            <div className="ops-kpi rounded-xl border border-border bg-secondary/70 px-3 py-2">
                                                <p className="text-[10px] uppercase tracking-wide text-muted-foreground">Nacelle</p>
                                                <p className="text-lg font-semibold text-foreground">{selected.nacelleTempC}<span className="text-xs text-muted-foreground"> °C</span></p>
                                            </div>
                                            <div className="ops-kpi rounded-xl border border-border bg-secondary/70 px-3 py-2">
                                                <p className="text-[10px] uppercase tracking-wide text-muted-foreground">Vibration</p>
                                                <p className="text-lg font-semibold text-foreground">{selected.vibrationMmS}<span className="text-xs text-muted-foreground"> mm/s</span></p>
                                            </div>
                                        </div>
                                    </div>
                                </section>

                                {/* 2 — Workers timetable (primary) + live analytics / SLA sidebar */}
                                <div className="ops-section grid grid-cols-1 gap-4 lg:grid-cols-3">
                                {/* Workers timetable — primary scheduling board (moved up as the first major section under the hero) */}
                                <section className="ops-section ops-timetable relative overflow-hidden rounded-2xl border border-cyan-500/25 bg-card p-4 shadow-[0_12px_30px_rgba(18,50,75,0.1)] lg:col-span-2">
                                    <div className="pointer-events-none absolute inset-0 bg-[radial-gradient(circle_at_88%_-30%,rgba(6,182,212,0.18),transparent_55%),radial-gradient(circle_at_5%_130%,rgba(16,185,129,0.12),transparent_50%)]" />
                                    <div className="relative">
                                        <div className="flex flex-wrap items-end justify-between gap-3">
                                            <div className="min-w-0">
                                                <p className="text-[11px] font-semibold uppercase tracking-[0.22em] text-primary">Workers timetable</p>
                                                <h3 className="mt-1 text-lg font-bold text-foreground">Field crew schedule</h3>
                                                <p className="mt-0.5 text-xs text-muted-foreground">All {MOCK_WORKIQ_RESPONDERS.length} technicians across shifts · assign work orders for <span className="font-semibold text-foreground">{selected.id}</span> ({suggestedComponent} · {suggestedPriority}).</p>
                                            </div>
                                            <button
                                                type="button"
                                                onClick={() => setTechPopupOpen(true)}
                                                className="ops-raise-btn inline-flex items-center gap-1.5 rounded-xl bg-primary px-4 py-2 text-sm font-semibold text-white shadow-[0_12px_30px_rgba(6,182,212,0.4)] hover:bg-primary/90"
                                            >
                                                <span aria-hidden="true">＋</span> Add work order
                                            </button>
                                        </div>

                                        {woMessage && <p className="mt-2 rounded-lg border border-cyan-500/25 bg-cyan-500/[0.07] px-3 py-1.5 text-xs text-primary">{woMessage}</p>}

                                        <div className="mt-3 grid grid-cols-1 gap-3 md:grid-cols-3">
                                            {([
                                                { key: "day", label: "Day", hint: "07:00–15:00" },
                                                { key: "swing", label: "Swing", hint: "15:00–23:00" },
                                                { key: "night", label: "Night", hint: "23:00–07:00" },
                                            ] as const).map((col) => {
                                                const crew = MOCK_WORKIQ_RESPONDERS.filter((w) => w.shift === col.key);
                                                return (
                                                    <div key={col.key} className="rounded-xl border border-border bg-secondary/50 p-2.5">
                                                        <div className="mb-2 flex items-center justify-between">
                                                            <div className="flex items-center gap-2">
                                                                <span className="h-2 w-2 rounded-full bg-cyan-400" />
                                                                <p className="text-xs font-semibold uppercase tracking-wide text-foreground">{col.label}</p>
                                                            </div>
                                                            <p className="text-[10px] text-muted-foreground">{col.hint} · {crew.length}</p>
                                                        </div>
                                                        {crew.length === 0 ? (
                                                            <p className="rounded-lg border border-border bg-card px-2 py-3 text-center text-[11px] text-muted-foreground">No crew on this shift.</p>
                                                        ) : (
                                                            <ul className="space-y-2">
                                                                {crew.map((person) => {
                                                                    const load = responderLoad[person.id] ?? 0;
                                                                    const workerOrders = maintenanceOrders
                                                                        .filter((o) => o.assignee === person.name)
                                                                        .sort((a, b) => new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime());
                                                                    return (
                                                                        <li key={person.id} className="ops-worker rounded-xl border border-border bg-card p-2.5">
                                                                            <div className="flex items-start gap-2.5">
                                                                                <img src={person.photo} alt={`${person.name} portrait`} className="h-11 w-11 shrink-0 rounded-lg border border-input object-cover" />
                                                                                <div className="min-w-0 flex-1">
                                                                                    <div className="flex items-center gap-1.5">
                                                                                        <p className="truncate text-sm font-semibold text-foreground">{person.name}</p>
                                                                                        {person.onCall && <span className="shrink-0 rounded-full bg-emerald-500/15 px-1.5 py-0.5 text-[9px] font-semibold uppercase tracking-wide text-wind-healthy ring-1 ring-emerald-500/40">On-call</span>}
                                                                                    </div>
                                                                                    <p className="truncate text-[11px] text-muted-foreground">{person.role}</p>
                                                                                </div>
                                                                                <span className="shrink-0 rounded-md bg-secondary px-1.5 py-0.5 text-[10px] text-muted-foreground ring-1 ring-[#2a313b]">Load {load}</span>
                                                                            </div>
                                                                            <div className="mt-2 flex flex-wrap items-center gap-1">
                                                                                {person.skills.map((skill) => (
                                                                                    <span key={skill} className="rounded-md bg-cyan-500/10 px-1.5 py-0.5 text-[10px] text-primary ring-1 ring-cyan-500/30">{skill}</span>
                                                                                ))}
                                                                                <span className="ml-auto text-[10px] text-muted-foreground">ETA {person.etaMin}m</span>
                                                                            </div>
                                                                            <div className="mt-2 rounded-lg border border-border bg-secondary/60 p-2">
                                                                                <p className="text-[10px] uppercase tracking-wide text-muted-foreground">Assigned ({workerOrders.length})</p>
                                                                                {workerOrders.length === 0 ? (
                                                                                    <p className="mt-1 text-[11px] text-muted-foreground">No active work orders.</p>
                                                                                ) : (
                                                                                    <ul className="mt-1 space-y-1">
                                                                                        {workerOrders.slice(0, 2).map((o) => {
                                                                                            const dot = o.priority === "P1" ? "bg-rose-500" : o.priority === "P2" ? "bg-amber-500" : "bg-emerald-500";
                                                                                            const chip = o.priority === "P1" ? "text-wind-alarm" : o.priority === "P2" ? "text-wind-warning" : "text-wind-healthy";
                                                                                            return (
                                                                                                <li key={o.id ?? `${o.turbineId}-${o.createdAt}`} className="flex items-center gap-1.5 text-[11px]">
                                                                                                    <span className={`h-1.5 w-1.5 shrink-0 rounded-full ${dot}`} />
                                                                                                    <span className="truncate text-muted-foreground">{o.turbineId} · {o.component}</span>
                                                                                                    <span className={`ml-auto shrink-0 font-semibold ${chip}`}>{o.priority}</span>
                                                                                                    <span className="shrink-0 capitalize text-muted-foreground">{o.status}</span>
                                                                                                </li>
                                                                                            );
                                                                                        })}
                                                                                    </ul>
                                                                                )}
                                                                            </div>
                                                                            <button
                                                                                type="button"
                                                                                onClick={() => void handleDispatchResponder(person)}
                                                                                className="mt-2 w-full rounded-lg border border-cyan-500/40 bg-cyan-500/10 px-2 py-1.5 text-[11px] font-semibold text-primary transition-colors hover:bg-accent"
                                                                            >
                                                                                Assign {suggestedPriority} to {person.name.split(" ")[0]}
                                                                            </button>
                                                                        </li>
                                                                    );
                                                                })}
                                                            </ul>
                                                        )}
                                                    </div>
                                                );
                                            })}
                                        </div>
                                    </div>
                                </section>

                                    {/* Right sidebar: live analytics + SLA / escalation */}
                                    <div className="space-y-4">
                                        <Panel title="Live analytics">
                                            <div>
                                                <div className="mb-1 flex items-center justify-between gap-2">
                                                    <p className="text-xs text-muted-foreground">Power trend (live)</p>
                                                    <div className="flex overflow-hidden rounded border border-border text-[10px]">
                                                        {HISTORY_WINDOWS.map((window) => (
                                                            <button key={window} type="button" onClick={() => setHistoryWindow(window)} className={`px-2 py-1 ${historyWindow === window ? "bg-primary text-white" : "bg-card text-muted-foreground"}`}>
                                                                {window}
                                                            </button>
                                                        ))}
                                                    </div>
                                                </div>
                                                <Sparkline values={powerHistory} color={STATUS_TEXT_COLORS[selected.status]} forecast={fc} />
                                            </div>
                                            <div className="mt-2 rounded-xl border border-cyan-900/60 bg-secondary px-2 py-2 text-xs">
                                                <div className="flex items-center justify-between gap-2">
                                                    <span className="text-muted-foreground">Forecast</span>
                                                    <div className="flex overflow-hidden rounded border border-border text-[10px]">
                                                        {[3, 5, 10].map((h) => (
                                                            <button
                                                                key={h}
                                                                type="button"
                                                                onClick={() => setForecastHorizon(h)}
                                                                aria-label={`Forecast horizon ${h} ticks`}
                                                                className={`px-2 py-0.5 ${forecastHorizon === h ? "bg-primary text-white" : "bg-card text-muted-foreground"}`}
                                                            >
                                                                +{h}t
                                                            </button>
                                                        ))}
                                                    </div>
                                                </div>
                                                <div className="mt-1 flex items-center justify-between">
                                                    <span className="text-muted-foreground">+{forecastHorizon} ticks projected</span>
                                                    <span className="font-semibold text-primary">{forecast.toLocaleString()} kW</span>
                                                </div>
                                                <div className="mt-0.5 flex items-center justify-between text-[11px] text-muted-foreground">
                                                    <span>Range {fc.lo.toLocaleString()}–{fc.hi.toLocaleString()} kW</span>
                                                    <span>Confidence {fc.confidence}%</span>
                                                </div>
                                                <div className="mt-1.5 grid grid-cols-3 gap-1">
                                                    {multiForecast.map((m) => (
                                                        <div key={m.h} className="rounded bg-card px-1.5 py-1 text-center">
                                                            <div className="text-[10px] text-muted-foreground">+{m.h}t</div>
                                                            <div className="text-[11px] font-medium text-primary">{m.value.toLocaleString()}</div>
                                                        </div>
                                                    ))}
                                                </div>
                                            </div>
                                        </Panel>

                                        <Panel title="SLA & escalation">
                                            {needsEscalation && (
                                                <div className="mb-3 rounded-xl border border-rose-500/40 bg-rose-500/10 px-3 py-2.5 text-[11px] text-wind-alarm">
                                                    <p>No responder above {escalationThreshold}% match for {suggestedPriority}. Escalate to manager.</p>
                                                    <button
                                                        type="button"
                                                        onClick={() => void handleEscalateManager()}
                                                        className="mt-1.5 w-full rounded-lg bg-wind-alarm px-3 py-1.5 text-[11px] font-semibold text-white hover:bg-wind-alarm/90"
                                                    >
                                                        Escalate to Ops Duty Manager
                                                    </button>
                                                </div>
                                            )}
                                            <div className={`rounded-xl border px-3 py-2.5 text-[11px] ${isSlaOverdue ? "border-rose-500/45 bg-rose-500/10 text-wind-alarm" : "border-border bg-secondary text-muted-foreground"}`}>
                                                <div className="flex items-center gap-2.5" role="group" aria-label={`SLA ${orderPriority}: ${slaState.label}, ${Math.round(slaState.fraction * 100)}% of window elapsed`}>
                                                    <svg viewBox="0 0 36 36" className="h-11 w-11 shrink-0" aria-hidden="true">
                                                        <circle cx="18" cy="18" r="15.5" fill="none" stroke="var(--wind-border)" strokeWidth="4" />
                                                        <circle
                                                            cx="18"
                                                            cy="18"
                                                            r="15.5"
                                                            fill="none"
                                                            stroke={slaTextColor}
                                                            strokeWidth="4"
                                                            strokeLinecap="round"
                                                            strokeDasharray={`${(slaState.fraction * 97.4).toFixed(1)} 97.4`}
                                                            transform="rotate(-90 18 18)"
                                                        />
                                                        <text x="18" y="20.5" textAnchor="middle" fontSize="9" fill="var(--wind-ink)" fontWeight="600">{Math.round(slaState.fraction * 100)}%</text>
                                                    </svg>
                                                    <div className="min-w-0 flex-1">
                                                        <p className="flex items-center justify-between gap-2">
                                                            <span>SLA {orderPriority}</span>
                                                            <span className="font-semibold" style={{ color: slaTextColor }}>{slaState.label}</span>
                                                        </p>
                                                        <p className="mt-0.5 text-[10px] text-muted-foreground">
                                                            {isSlaOverdue ? `Overdue by ${Math.max(0, (orderAgeMin ?? orderSlaMin) - orderSlaMin)} min` : `${slaRemainingMin} min remaining of ${orderSlaMin} min budget`}
                                                        </p>
                                                    </div>
                                                </div>
                                                {isSlaOverdue && canEscalateRegional && (
                                                    <button
                                                        type="button"
                                                        onClick={() => void handleEscalateRegional()}
                                                        className="mt-2 w-full rounded-lg bg-wind-alarm px-2 py-1.5 text-[11px] font-semibold text-white hover:bg-wind-alarm/90"
                                                    >
                                                        Escalate to Regional Reliability Lead
                                                    </button>
                                                )}
                                                {escalationStage !== "none" && <p className="mt-1 text-[10px] text-wind-warning">Escalation stage: {escalationStage.toUpperCase()}</p>}
                                                <ul className="mt-2 space-y-1">
                                                    {escalationTimeline.map((entry, i) => {
                                                        const dot = entry.state === "done" ? STATUS_TEXT_COLORS.healthy : entry.state === "current" ? slaTextColor : "var(--wind-muted)";
                                                        return (
                                                            <li key={entry.id} className="flex items-start gap-2">
                                                                <div className="flex flex-col items-center">
                                                                    <span className="mt-0.5 h-2.5 w-2.5 rounded-full border border-border" style={{ backgroundColor: dot }} />
                                                                    {i < escalationTimeline.length - 1 && <span className="h-3 w-px bg-[#48667b]" />}
                                                                </div>
                                                                <div className="min-w-0 flex-1 leading-tight">
                                                                    <p className={`truncate text-[11px] ${entry.state === "pending" ? "text-muted-foreground" : "text-foreground"}`}>{entry.label}</p>
                                                                    <p className="text-[9px] uppercase tracking-wide" style={{ color: dot }}>{entry.state} · {entry.note}</p>
                                                                </div>
                                                            </li>
                                                        );
                                                    })}
                                                </ul>
                                            </div>
                                        </Panel>
                                    </div>
                                </div>

                                {/* 3 — Work orders board + dispatch notes */}
                                <div className="ops-section grid grid-cols-1 gap-4 lg:grid-cols-3">
                                    <div className="lg:col-span-2">
                                        <Panel title={`Work orders (${maintenanceOrders.length})`}>
                                            {maintenanceOrders.length === 0 ? (
                                                <p className="text-xs text-muted-foreground">No work orders yet. Add one from the Workers timetable above.</p>
                                            ) : (
                                                <ul className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                                                    {maintenanceOrders.slice(0, 8).map((o) => {
                                                        const ageMin = elapsedMinutesSince(o.createdAt);
                                                        const bar = o.priority === "P1" ? "bg-rose-500" : o.priority === "P2" ? "bg-amber-500" : "bg-emerald-500";
                                                        const chip = o.priority === "P1" ? "bg-rose-500/10 text-wind-alarm ring-rose-500/40" : o.priority === "P2" ? "bg-amber-500/10 text-wind-warning ring-amber-500/40" : "bg-emerald-500/10 text-wind-healthy ring-emerald-500/40";
                                                        return (
                                                            <li key={o.id ?? `${o.turbineId}-${o.createdAt}`} className="ops-order-card relative overflow-hidden rounded-xl border border-border bg-card py-2.5 pl-4 pr-3">
                                                                <span className={`absolute left-0 top-0 h-full w-1 ${bar}`} />
                                                                <div className="flex items-center justify-between gap-2">
                                                                    <div className="min-w-0">
                                                                        <p className="truncate text-sm font-semibold text-foreground">{o.turbineId}</p>
                                                                        <p className="truncate text-[11px] text-muted-foreground">{o.component}</p>
                                                                    </div>
                                                                    <span className={`shrink-0 rounded-full px-2 py-0.5 text-[10px] font-semibold ring-1 ${chip}`}>{o.priority}</span>
                                                                </div>
                                                                <div className="mt-2 flex items-center justify-between text-[11px] text-muted-foreground">
                                                                    <span className="capitalize">{o.status}</span>
                                                                    <span>{ageMin} min old</span>
                                                                </div>
                                                                <div className="mt-1 flex items-center justify-between text-[11px]">
                                                                    <span className="text-muted-foreground">Assignee</span>
                                                                    <span className="truncate text-muted-foreground">{o.assignee || "Unassigned"}</span>
                                                                </div>
                                                            </li>
                                                        );
                                                    })}
                                                </ul>
                                            )}
                                        </Panel>
                                    </div>

                                    <Panel
                                        title="Dispatch notes (ontology)"
                                        action={
                                            <button type="button" onClick={loadNotes} className="text-xs text-wind-healthy hover:text-wind-healthy" title="Refresh from backend">
                                                {notesLoading ? "…" : "↻"}
                                            </button>
                                        }
                                    >
                                        {notes.length === 0 ? (
                                            <p className="text-xs text-muted-foreground">No notes yet. Use the writeback form to persist one to the backend.</p>
                                        ) : (
                                            <ul className="space-y-1 text-xs">
                                                {notes.map((n) => (
                                                    <li key={n.id ?? `${n.turbineId}-${n.createdAt}`} className="rounded bg-secondary px-2 py-1">
                                                        <div className="flex items-center justify-between">
                                                            <span className="text-foreground">{n.turbineId}</span>
                                                            <span style={{ color: STATUS_TEXT_COLORS[n.status as TurbineStatus] ?? "var(--wind-muted)" }}>
                                                                {n.status} · {n.powerKw.toLocaleString()} kW
                                                            </span>
                                                        </div>
                                                        {n.note && <p className="mt-0.5 truncate text-[11px] text-muted-foreground" title={n.note}>{n.note}</p>}
                                                    </li>
                                                ))}
                                            </ul>
                                        )}
                                    </Panel>
                                </div>

                                {/* 3.5 — Tools & advanced: relocated dispatch console controls (what-if, writeback, quality & roster) */}
                                <section className="ops-section">
                                    <Panel title="Tools & advanced">
                                        <p className="mb-3 text-[11px] text-muted-foreground">Dispatch planning, ontology writeback, quality checks and the responder roster — collapsed by default; expand what you need.</p>
                                        <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
                                            {/* What-if planning — collapsible; feeds the scenario used by every raised work order */}
                                            <details className="wow-disclosure">
                                                <summary>What-if planning</summary>
                                                <div className="wow-disclosure-body">
                                                    <div className="rounded-xl border border-border bg-secondary/60 p-3">
                                                        <p className="text-[11px] font-semibold uppercase tracking-wide text-muted-foreground">Simulate intervention</p>
                                                        <p className="mb-2 mt-0.5 text-[11px] text-muted-foreground">Model curtailment and a maintenance window against {selected.id}'s current output baseline. These values are attached to every work order you raise.</p>
                                                        <div className="grid grid-cols-3 gap-2 text-xs text-muted-foreground">
                                                            <label className="flex flex-col gap-1">
                                                                Curtail %
                                                                <input type="number" min={0} max={100} value={simCurtail} onChange={(e) => setSimCurtail(Number(e.target.value))} aria-label="Curtailment percent" className="rounded-lg border border-border bg-card px-2 py-1 text-foreground" />
                                                            </label>
                                                            <label className="flex flex-col gap-1">
                                                                Downtime (t)
                                                                <input type="number" min={0} max={simHorizon} value={simDowntime} onChange={(e) => setSimDowntime(Number(e.target.value))} aria-label="Maintenance downtime ticks" className="rounded-lg border border-border bg-card px-2 py-1 text-foreground" />
                                                            </label>
                                                            <label className="flex flex-col gap-1">
                                                                Horizon (t)
                                                                <input type="number" min={1} max={96} value={simHorizon} onChange={(e) => setSimHorizon(Number(e.target.value))} aria-label="Scenario horizon ticks" className="rounded-lg border border-border bg-card px-2 py-1 text-foreground" />
                                                            </label>
                                                        </div>
                                                        <dl className="mt-3 grid grid-cols-2 gap-x-4 gap-y-1 text-sm text-muted-foreground">
                                                            <div className="flex justify-between"><dt className="text-muted-foreground">Projected output</dt><dd>{scenario.projectedKw.toLocaleString()} kW</dd></div>
                                                            <div className="flex justify-between"><dt className="text-muted-foreground">Running</dt><dd>{scenario.runningTicks}/{simHorizon} t</dd></div>
                                                            <div className="col-span-2 flex justify-between border-t border-border pt-1"><dt className="text-muted-foreground">Energy vs baseline</dt><dd className={scenario.energyDeltaKwt < 0 ? "text-wind-alarm" : "text-wind-healthy"}>{scenario.energyDeltaKwt >= 0 ? "+" : ""}{scenario.energyDeltaKwt.toLocaleString()} kW·t</dd></div>
                                                        </dl>
                                                    </div>
                                                </div>
                                            </details>

                                            {/* Expert controls — collapsed by default */}
                                            <details className="wow-disclosure">
                                                <summary>Advanced dispatch &amp; writeback</summary>
                                                <div className="wow-disclosure-body space-y-2">
                                                    <p className="text-[11px] text-muted-foreground">
                                                        Current mode: <span className={canWriteback ? "text-wind-healthy" : "text-wind-warning"}>{canWriteback ? "Operator" : "Viewer"}</span>
                                                        {canWriteback ? " — ontology writeback enabled." : " — writeback is read-only, but dispatch/escalation demo actions auto-switch to Operator."}
                                                    </p>
                                                    <div className="flex gap-2">
                                                        <label className="flex-1 text-xs text-muted-foreground">
                                                            Action
                                                            <select
                                                                value={wbAction}
                                                                onChange={(e) => setWbAction(e.target.value)}
                                                                disabled={!canWriteback}
                                                                className="mt-1 w-full rounded border border-border bg-card px-2 py-1 text-sm text-foreground"
                                                            >
                                                                {["Acknowledge", "Inspect", "Throttle", "Boost", "Shutdown"].map((a) => (
                                                                    <option key={a} value={a}>{a}</option>
                                                                ))}
                                                            </select>
                                                        </label>
                                                        <label className="flex-1 text-xs text-muted-foreground">
                                                            Setpoint (kW)
                                                            <input
                                                                type="number"
                                                                value={wbSetpoint}
                                                                onChange={(e) => setWbSetpoint(e.target.value)}
                                                                disabled={!canWriteback}
                                                                placeholder={String(selected.powerKw)}
                                                                className="mt-1 w-full rounded border border-border bg-card px-2 py-1 text-sm text-foreground"
                                                            />
                                                        </label>
                                                    </div>
                                                    <input
                                                        value={wbNote}
                                                        onChange={(e) => setWbNote(e.target.value)}
                                                        disabled={!canWriteback}
                                                        placeholder="Optional note…"
                                                        className="w-full rounded border border-border bg-card px-2 py-1 text-sm text-foreground"
                                                    />
                                                    <button
                                                        type="button"
                                                        onClick={handleWriteback}
                                                        disabled={!canWriteback}
                                                        className="w-full rounded-lg bg-wind-healthy px-3 py-2 text-sm font-medium text-white hover:bg-wind-healthy/90 disabled:cursor-not-allowed disabled:opacity-50"
                                                    >
                                                        {canWriteback ? `Write ${wbAction} to ontology` : "Viewer mode — writeback disabled"}
                                                    </button>
                                                    {writebackMessage && <p className="text-xs text-wind-healthy">{writebackMessage}</p>}
                                                </div>
                                            </details>

                                            <details className="wow-disclosure">
                                                <summary>Dispatch quality &amp; evidence</summary>
                                                <div className="wow-disclosure-body space-y-2 text-[10px]">
                                                    <div>
                                                        <p className="text-muted-foreground">Dispatch quality score: <span className="font-semibold text-foreground">{dispatchQuality.score}%</span></p>
                                                        <div className="mt-1 grid grid-cols-2 gap-x-2 gap-y-0.5 text-muted-foreground">
                                                            {dispatchQuality.checks.map((check) => (
                                                                <span key={check.label} className={check.ok ? "text-wind-healthy" : "text-wind-warning"}>
                                                                    {check.ok ? "OK" : "WARN"} {check.label}
                                                                </span>
                                                            ))}
                                                        </div>
                                                        <button
                                                            type="button"
                                                            onClick={handleRunDispatchQualityCheck}
                                                            className="mt-1.5 w-full rounded border border-input bg-accent px-2 py-1 text-[11px] font-medium text-foreground hover:bg-accent"
                                                        >
                                                            Run Dispatch Quality Check
                                                        </button>
                                                    </div>
                                                    <div className="grid grid-cols-2 gap-1.5">
                                                        {matchingEvidence.map((ev) => {
                                                            const active = selectedEvidence?.id === ev.id;
                                                            return (
                                                                <button
                                                                    key={ev.id}
                                                                    type="button"
                                                                    onClick={() => setSelectedEvidenceId(ev.id)}
                                                                    className={`rounded border p-1 text-left ${active ? "border-cyan-500" : "border-border hover:border-slate-500"}`}
                                                                >
                                                                    <img src={ev.image} alt={ev.label} className="h-14 w-full rounded object-cover" />
                                                                    <p className="mt-0.5 truncate text-[10px] text-muted-foreground" title={ev.label}>{ev.label}</p>
                                                                </button>
                                                            );
                                                        })}
                                                    </div>
                                                    {selectedEvidence && <p className="text-[10px] text-muted-foreground">Selected evidence: {selectedEvidence.label}</p>}
                                                </div>
                                            </details>

                                            <details className="wow-disclosure">
                                                <summary>Responder roster &amp; filters</summary>
                                                <div className="wow-disclosure-body space-y-1.5">
                                                    <div className="grid grid-cols-2 gap-1.5 text-[10px]">
                                                        <label className="rounded border border-border bg-secondary px-1.5 py-1 text-muted-foreground">
                                                            Shift
                                                            <select
                                                                value={responderShiftFilter}
                                                                onChange={(e) => setResponderShiftFilter(e.target.value as "all" | "day" | "swing" | "night")}
                                                                className="mt-0.5 w-full bg-transparent text-foreground outline-none"
                                                            >
                                                                <option value="all">All</option>
                                                                <option value="day">Day</option>
                                                                <option value="swing">Swing</option>
                                                                <option value="night">Night</option>
                                                            </select>
                                                        </label>
                                                        <button
                                                            type="button"
                                                            onClick={() => setOnCallOnly((v) => !v)}
                                                            className={`rounded border px-1.5 py-1 text-left ${onCallOnly ? "border-input bg-accent text-foreground" : "border-border bg-secondary text-muted-foreground"}`}
                                                        >
                                                            On-call only: {onCallOnly ? "ON" : "OFF"}
                                                        </button>
                                                    </div>
                                                    <div className="flex flex-wrap items-center gap-1 rounded border border-border bg-card px-2 py-1 text-[10px]" aria-label="Responder availability board">
                                                        <span className="font-semibold uppercase tracking-wide text-primary/90">Roster</span>
                                                        <span className="text-muted-foreground">{responderAvailability.total} in scope</span>
                                                        <span className="text-wind-healthy">· {responderAvailability.onCall} on-call</span>
                                                        <span className="text-primary">· {responderAvailability.free} free</span>
                                                        <span className="ml-auto text-muted-foreground">D{responderAvailability.byShift.day} · S{responderAvailability.byShift.swing} · N{responderAvailability.byShift.night}</span>
                                                    </div>
                                                    <ul className="space-y-1.5">
                                                        {suggestedResponders.map((person) => (
                                                            <li key={person.id} className="rounded border border-border bg-secondary px-2 py-1.5">
                                                                <div className="flex items-center gap-2">
                                                                    <img src={person.photo} alt={`${person.name} portrait`} className="h-8 w-8 rounded-md border border-input object-cover" />
                                                                    <div className="min-w-0 flex-1">
                                                                        <p className="truncate text-xs font-medium text-foreground">{person.name}</p>
                                                                        <p className="truncate text-[11px] text-muted-foreground">{person.role}</p>
                                                                    </div>
                                                                    <div className="text-right">
                                                                        <p className="text-[11px] font-semibold text-foreground">{Math.round(person.score)}%</p>
                                                                        <p className="text-[10px] text-muted-foreground">match</p>
                                                                    </div>
                                                                </div>
                                                                <p className="mt-1 text-[10px] text-muted-foreground">{person.reason}</p>
                                                                <p className="mt-0.5 text-[10px] text-muted-foreground">Shift {person.shift} · On-call {person.onCall ? "yes" : "no"} · Active {person.currentLoad}</p>
                                                                <button
                                                                    type="button"
                                                                    onClick={() => void handleDispatchResponder(person)}
                                                                    className="mt-1.5 w-full rounded bg-primary px-2 py-1 text-[11px] font-medium text-white hover:bg-primary/90"
                                                                >
                                                                    {`Dispatch ${person.name.split(" ")[0]}`}
                                                                </button>
                                                            </li>
                                                        ))}
                                                        {suggestedResponders.length === 0 && (
                                                            <li className="rounded border border-border bg-secondary px-2 py-1.5 text-[11px] text-muted-foreground">
                                                                No responders available for selected filter.
                                                            </li>
                                                        )}
                                                    </ul>
                                                </div>
                                            </details>
                                        </div>
                                    </Panel>
                                </section>

                                {/* 4 — Signal thresholds (governance) */}
                                <section className="ops-section">
                                    <Panel
                                        title="Signal thresholds"
                                        action={
                                            <span
                                                className={`rounded-full px-2 py-0.5 text-[10px] font-medium ${thresholdsPublished != null ? "bg-emerald-100 text-wind-healthy" : "bg-secondary text-muted-foreground"}`}
                                                title="Bands seeded from SIGNAL_METADATA and published to the Rayfin app backend"
                                            >
                                                {thresholdsPublished != null ? `● Published to Fabric (${thresholdsPublished})` : "○ Pending"}
                                            </span>
                                        }
                                    >
                                        <p className="mb-2 text-[11px] text-muted-foreground">
                                            The single source of truth for warn / alarm bands. These drive turbine status, the
                                            relationship-graph tooltips, and the digital-twin meters — and are published to the
                                            Rayfin app backend so they are auditable outside the client.
                                        </p>
                                        <div className="overflow-hidden rounded border border-border">
                                            <table className="w-full text-left text-xs">
                                                <thead className="bg-card text-muted-foreground">
                                                    <tr>
                                                        <th className="px-2 py-1 font-medium">Signal</th>
                                                        <th className="px-2 py-1 font-medium">Ontology property</th>
                                                        <th className="px-2 py-1 font-medium">Bands</th>
                                                        <th className="px-2 py-1 font-medium">Governs health</th>
                                                    </tr>
                                                </thead>
                                                <tbody>
                                                    {thresholdRows().map((row) => (
                                                        <tr key={row.signalKey} className="border-t border-border">
                                                            <td className="px-2 py-1 capitalize text-foreground">{row.signalKey}</td>
                                                            <td className="px-2 py-1 text-primary">{row.ontologyProperty}</td>
                                                            <td className="px-2 py-1 text-muted-foreground">{formatBand(row)}</td>
                                                            <td className="px-2 py-1">
                                                                {row.governsHealth
                                                                    ? <span className="text-wind-healthy">yes</span>
                                                                    : <span className="text-muted-foreground">no</span>}
                                                            </td>
                                                        </tr>
                                                    ))}
                                                </tbody>
                                            </table>
                                        </div>
                                    </Panel>
                                </section>
                            </div>
                        </div>
                    )}

                    {view === "ask" && (
                        <div className="ask-copilot h-full overflow-y-auto p-4">
                            <div className="ask-wow mx-auto max-w-3xl space-y-4">
                                <header className="ask-intro">
                                    <div className="ask-intro-top">
                                        <span className="ask-mark" aria-hidden="true">✦</span>
                                        <span className="ask-brand">IQ ASSISTANT · WIND TURBINE</span>
                                        <button type="button" className="ask-reset" disabled={askLoading}
                                            onClick={() => { setAskConversation([]); setAskResult(null); setAskError(null); setAskHistory([]); setQuestion(""); askCacheRef.current.clear(); }}>
                                            + New chat
                                        </button>
                                    </div>
                                    <h2>Let's explore your wind data</h2>
                                    <p>Ask a question, explore the answer and check its source.</p>
                                    <p className="ask-context-note">Fleet snapshot: {liveView ? "Fabric telemetry" : "simulated telemetry"}.</p>
                                    <p className="ask-context-note">Questions are sent individually; previous messages are not included as context.</p>
                                    {!isLocalDemoMode() && dataAgentWebUrl && (
                                        isDataAgentWebUrlAllowed ? (
                                            <div className="mt-3">
                                                <a href={dataAgentWebUrl} target="_blank" rel="noopener noreferrer"
                                                    className="inline-block rounded-lg border border-border px-3 py-2 text-sm font-semibold text-primary hover:bg-accent">
                                                    Open Wind Data Agent in Fabric ↗
                                                </a>
                                                <p className="ask-context-note">Opens a separate Fabric chat. Your account needs access to the agent and its data; this chat stays separate.</p>
                                            </div>
                                        ) : (
                                            <p role="alert" className="ask-context-note">Data Agent link must use an approved Fabric or Power BI HTTPS host.</p>
                                        )
                                    )}
                                </header>
                                {/* Hero: ask box */}
                                <div className="ask-composer relative overflow-hidden rounded-2xl p-5">
                                    <div className="flex items-start justify-between gap-3">
                                        <div className="flex items-center gap-3">
                                            <span aria-hidden="true" className="flex h-11 w-11 shrink-0 items-center justify-center rounded-xl bg-cyan-500/15 text-2xl">💬</span>
                                            <div>
                                                <h3 className="text-lg font-semibold leading-tight">Ask IQ</h3>
                                                <p className="text-xs text-muted-foreground">Choose a source for your question.</p>
                                            </div>
                                        </div>
                                        <span className="shrink-0 rounded-full bg-cyan-500/15 px-2.5 py-1 text-[10px] font-semibold text-primary">
                                            {isLocalDemoMode() ? "● Local demo · synthetic data"
                                                : askSource === "work-iq" ? (workIqUrl() ? "● Work IQ gateway configured" : "● Work IQ not configured")
                                                : askSource === "fabric-iq" ? (fabricIqUrl() ? "● Fabric IQ gateway configured" : "● Fabric IQ not configured")
                                                : fabricIqUrl() ? "● Power BI gateway configured" : isDataAgentConfigured() ? "● Data Agent configured" : "● Demo mode"}
                                        </span>
                                    </div>

                                    <label className="mt-4 block text-xs text-muted-foreground">
                                        Answer source
                                        <select aria-label="Answer source" value={askSource} disabled={askLoading}
                                            onChange={(event) => {
                                                const value = event.target.value;
                                                if (value === "auto" || value === "fabric-iq" || value === "work-iq") setAskSource(value);
                                            }}
                                            className="mt-1 block w-full rounded-lg border border-border bg-card px-3 py-2 text-sm text-foreground">
                                            <option value="auto">Automatic · fleet assistant</option>
                                            <option value="fabric-iq">Fabric IQ · Power BI</option>
                                            <option value="work-iq">Work IQ · Microsoft 365</option>
                                        </select>
                                    </label>
                                    {askSource !== "auto" && (
                                        <p className="mt-2 text-xs text-muted-foreground">
                                            {isLocalDemoMode()
                                                ? "Remote sources are disabled in local demo mode."
                                                : (askSource === "fabric-iq" ? fabricIqUrl() : workIqUrl())
                                                ? "Gateway configured; access and connectivity are verified when you ask."
                                                : `${askSource === "fabric-iq" ? "Fabric IQ" : "Work IQ"} gateway is not configured.`}
                                            {askSource === "work-iq" && " Your question is sent to the Microsoft 365 gateway; no fleet context is included."}
                                        </p>
                                    )}

                                    <div className="relative mt-4">
                                        <textarea
                                            value={question}
                                            onChange={(e) => setQuestion(e.target.value)}
                                            aria-label="Fleet question"
                                            maxLength={2000}
                                            onKeyDown={(e) => { if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) { e.preventDefault(); if (!askLoading) void runAsk(); } }}
                                            rows={3}
                                            placeholder="Ask about output, alarms, vibration, wind, dispatch notes…"
                                            className="w-full resize-none rounded-xl border border-border bg-card px-3 py-2.5 text-sm focus:border-primary focus:outline-none"
                                        />
                                        <span className="pointer-events-none absolute bottom-2 right-3 text-[10px] text-muted-foreground">Enter to send · Shift+Enter for a new line</span>
                                    </div>

                                    <button
                                        type="button"
                                        onClick={() => void runAsk()}
                                        disabled={askLoading}
                                        className="mt-3 flex w-full items-center justify-center gap-2 rounded-xl bg-primary px-3 py-2.5 text-sm font-semibold text-white shadow-[0_12px_30px_rgba(6,182,212,0.45)] transition-all duration-200 hover:-translate-y-[1px] hover:bg-primary/90 disabled:cursor-not-allowed disabled:opacity-50"
                                    >
                                        <span aria-hidden="true">{askLoading ? "⏳" : "✨"}</span>
                                        {askLoading ? "Thinking…" : askSource === "work-iq" ? "Ask Work IQ" : "Ask Fabric IQ"}
                                    </button>

                                    {askSource !== "work-iq" && <div className="mt-4">
                                        <p className="mb-1.5 text-[10px] font-semibold uppercase tracking-[0.16em] text-muted-foreground">Try asking</p>
                                        {fabricIqUrl() && !isLocalDemoMode() && (
                                            <div className="mb-2 flex flex-wrap gap-1.5">
                                                {FABRIC_IQ_QUESTIONS.map((q) => (
                                                    <button key={q} type="button" disabled={askLoading}
                                                        onClick={() => { setQuestion(q); void runAsk(q); }}
                                                        className="rounded-full border border-cyan-700 px-3 py-1 text-[11px] text-primary disabled:opacity-50">
                                                        {q}
                                                    </button>
                                                ))}
                                            </div>
                                        )}
                                        <div className="flex flex-wrap gap-1.5">
                                            {SUGGESTED.map((q) => (
                                                <button
                                                    key={q}
                                                    type="button"
                                                    disabled={askLoading}
                                                    onClick={() => { setQuestion(q); void runAsk(q); }}
                                                    className="rounded-full border border-border bg-secondary px-3 py-1 text-[11px] text-muted-foreground transition-all duration-200 hover:-translate-y-[1px] hover:border-cyan-500 hover:text-primary"
                                                >
                                                    {q}
                                                </button>
                                            ))}
                                        </div>
                                    </div>}
                                </div>

                                {askError && (
                                    <div role="alert" className="ask-error flex items-center gap-2 rounded-xl border border-red-800/60 bg-rose-50 px-3 py-2 text-xs text-wind-alarm">
                                        <span aria-hidden="true">⚠️</span>{askError}
                                    </div>
                                )}

                                {/* Answer */}
                                {askResult && (
                                    <div ref={askThreadRef} role="log" aria-label="Conversation" aria-live="polite" className="ask-thread rounded-2xl p-4">
                                        {askConversation.slice(0, -1).map((entry, i) => (
                                            <div className="ask-turn" key={`${entry.result.generatedAt}-${i}`}>
                                                <p className="ask-user-message">{entry.question}</p>
                                                <div className="ask-previous-answer">
                                                    <strong>✦ Wind assistant</strong>
                                                    <span className="ask-source">{sourceLabel(entry.result.source)}</span>
                                                    {entry.result.fallbackReason === "fabric-iq-unavailable" && <p className="ask-fallback">Fabric IQ unavailable · operational fallback, not a Power BI result.</p>}
                                                    <p className="ask-answer-text">{entry.result.summary}</p>
                                                    {entry.result.evidence && entry.result.evidence.length > 0 && (
                                                        <ul>{entry.result.evidence.slice(0, 3).map((ev, j) => <li key={`${ev}-${j}`}>{ev}</li>)}</ul>
                                                    )}
                                                </div>
                                            </div>
                                        ))}
                                        <p className="ask-user-message">{askConversation[askConversation.length - 1]?.question}</p>
                                        <div className="flex flex-wrap items-center gap-2">
                                            <span aria-hidden="true" className="flex h-8 w-8 items-center justify-center rounded-lg bg-cyan-500/15 text-lg">🤖</span>
                                            <span className="text-sm font-semibold text-foreground">Wind assistant</span>
                                            <div className="ml-auto flex flex-wrap items-center gap-1.5">
                                                <span className="rounded-full bg-cyan-500/15 px-2 py-0.5 text-[10px] font-medium text-primary">
                                                    {sourceLabel(askResult.source)}
                                                </span>
                                                {typeof askResult.confidence === "number" && (
                                                    <span className="rounded-full bg-secondary px-2 py-0.5 text-[10px] font-medium text-foreground">{Math.round(askResult.confidence * 100)}% sure</span>
                                                )}
                                                {askResult.cacheHit && <span className="rounded-full bg-secondary px-2 py-0.5 text-[10px] text-muted-foreground">cached</span>}
                                            </div>
                                        </div>
                                        {askResult.fallbackReason === "fabric-iq-unavailable" && (
                                            <p className="mt-2 text-xs text-wind-warning">Fabric IQ is unavailable. Showing an operational fallback, not a Power BI result.</p>
                                        )}
                                        <p className="ask-answer-text mt-3 text-base leading-relaxed text-foreground">{askResult.summary}</p>
                                        {askResult.evidence && askResult.evidence.length > 0 && (
                                            <ul className="mt-3 space-y-1 text-xs text-muted-foreground">
                                                {askResult.evidence.slice(0, 3).map((ev, i) => (
                                                    <li key={`${ev}-${i}`} className="flex items-start gap-1.5"><span aria-hidden="true" className="text-primary">•</span>{ev}</li>
                                                ))}
                                            </ul>
                                        )}
                                        <div className="mt-3 rounded-lg border border-border bg-muted p-3">
                                            <div className="mb-1.5 flex items-center justify-between text-[10px] uppercase tracking-wide text-muted-foreground">
                                                <span>Dashboard snapshot · not answer evidence</span>
                                                <span>{visibleTurbines.length} turbines</span>
                                            </div>
                                            <HealthBar healthy={healthy} warning={warnings} alarm={alarms} />
                                            <div className="mt-1.5 flex flex-wrap gap-3 text-[11px] text-muted-foreground">
                                                <span className="flex items-center gap-1"><span aria-hidden="true" className="h-2 w-2 rounded-sm" style={{ background: STATUS_COLORS.healthy }} />{healthy} healthy</span>
                                                <span className="flex items-center gap-1"><span aria-hidden="true" className="h-2 w-2 rounded-sm" style={{ background: STATUS_COLORS.warning }} />{warnings} warning</span>
                                                <span className="flex items-center gap-1"><span aria-hidden="true" className="h-2 w-2 rounded-sm" style={{ background: STATUS_COLORS.alarm }} />{alarms} alarm</span>
                                            </div>
                                        </div>
                                        <p className="mt-2 text-[10px] text-muted-foreground">Answered {new Date(askResult.generatedAt).toLocaleTimeString()}</p>
                                    </div>
                                )}

                                {/* Suggested next steps */}
                                {(askResult || runHistory.length > 0 || demoRunLog.length > 0) && (
                                    <div className="ask-next rounded-2xl border border-cyan-500/30 bg-cyan-500/5 p-4">
                                        <p className="flex items-center gap-1.5 text-sm font-semibold text-primary"><span aria-hidden="true">🧭</span>Suggested next steps</p>
                                        <p className="mt-0.5 text-xs text-muted-foreground">Dive into analytics, compile the mission, or jump back to the fleet.</p>
                                        <div className="mt-3 flex flex-wrap items-center gap-2">
                                            <button
                                                type="button"
                                                onClick={handleOpenMissionReport}
                                                className="flex items-center gap-1.5 rounded-lg bg-primary px-3 py-1.5 text-xs font-semibold text-white shadow-[0_10px_28px_rgba(6,182,212,0.35)] transition-all duration-200 hover:-translate-y-[1px] hover:bg-primary/90"
                                            >
                                                <span aria-hidden="true">📄</span>Open mission report
                                            </button>
                                            <button
                                                type="button"
                                                onClick={() => setView("analytics")}
                                                className="flex items-center gap-1.5 rounded-lg border border-cyan-600/50 bg-accent px-3 py-1.5 text-xs font-medium text-primary transition-all duration-200 hover:-translate-y-[1px] hover:border-cyan-400 hover:text-primary"
                                            >
                                                <span aria-hidden="true">📊</span>Go to Analytics
                                            </button>
                                            <button
                                                type="button"
                                                onClick={() => setView("map")}
                                                className="flex items-center gap-1.5 rounded-lg border border-input bg-secondary px-3 py-1.5 text-xs font-medium text-foreground transition-all duration-200 hover:border-cyan-500/60 hover:text-primary"
                                            >
                                                <span aria-hidden="true">🗺</span>Back to fleet map
                                            </button>
                                            <button
                                                type="button"
                                                onClick={() => setView("operations")}
                                                className="flex items-center gap-1.5 rounded-lg border border-input bg-secondary px-3 py-1.5 text-xs font-medium text-foreground transition-all duration-200 hover:border-cyan-500/60 hover:text-primary"
                                            >
                                                <span aria-hidden="true">🛠</span>Open operations
                                            </button>
                                        </div>
                                    </div>
                                )}

                                {/* Advanced: connection test + diagnostics (tucked away) */}
                                <details className="ask-diagnostics group rounded-2xl border border-border bg-muted/60 px-4 py-3 text-muted-foreground">
                                    <summary className="flex cursor-pointer list-none items-center gap-2 text-xs font-medium text-muted-foreground marker:hidden">
                                        <span aria-hidden="true" className="transition-transform group-open:rotate-90">▸</span>
                                        <span aria-hidden="true">🔧</span>Advanced · connection &amp; diagnostics
                                    </summary>
                                    <div className="mt-3 space-y-3">
                                        <p className="text-[11px] text-muted-foreground">
                                            {isLocalDemoMode()
                                                ? "Local demo mode: synthetic telemetry only; no Fabric IQ or Data Agent requests are sent."
                                                : fabricIqUrl()
                                                ? "Analytics questions go to the Power BI gateway. Quick operational questions stay on the dashboard."
                                                : isDataAgentConfigured()
                                                ? "Routed to the deployed Fabric Data Agent (Lakehouse/Eventhouse), with a local fallback."
                                                : "Deterministic answers use the current telemetry snapshot and available Rayfin app data, not Fabric IQ. Configure VITE_FABRIC_IQ_URL for Power BI answers."}
                                        </p>
                                        <button
                                            type="button"
                                            onClick={() => void runAgentConnectionCheck()}
                                            disabled={agentCheckLoading || isLocalDemoMode() || !isDataAgentConfigured() || Boolean(fabricIqUrl())}
                                            className="flex items-center gap-1.5 rounded-lg border border-input bg-secondary px-3 py-1.5 text-xs font-medium text-foreground transition-all duration-200 hover:border-cyan-500 hover:text-primary disabled:opacity-50"
                                        >
                                            <span aria-hidden="true">🔌</span>{agentCheckLoading ? "Testing…" : "Test Data Agent"}
                                        </button>
                                        {agentCheckResult && (
                                            <div className={`rounded-lg border p-2 text-xs ${agentCheckResult.ok ? "border-emerald-700/70 bg-emerald-100 text-wind-healthy" : "border-red-800/70 bg-rose-50 text-wind-alarm"}`}>
                                                <p className="font-medium">{agentCheckResult.message}</p>
                                                <div className="mt-1 flex flex-wrap gap-3 text-[11px] opacity-90">
                                                    <span>Mode: {agentCheckResult.mode.toUpperCase()}</span>
                                                    <span>Auth: {agentCheckResult.authScheme}</span>
                                                    {agentCheckResult.transportUsed && <span>Transport: {agentCheckResult.transportUsed.toUpperCase()}</span>}
                                                    {agentCheckResult.transportTried.length > 0 && (
                                                        <span>Tried: {agentCheckResult.transportTried.map((t) => t.toUpperCase()).join(" → ")}</span>
                                                    )}
                                                </div>
                                                {agentCheckResult.url && <p className="mt-1 break-all text-[11px] opacity-90">URL: {agentCheckResult.url}</p>}
                                                {agentCheckResult.sampleAnswer && (
                                                    <p className="mt-1 text-[11px] opacity-90">Sample: {agentCheckResult.sampleAnswer.slice(0, 140)}</p>
                                                )}
                                            </div>
                                        )}
                                        {askResult?.queryText && <p className="text-[11px] text-muted-foreground">Trace: {askResult.queryText}</p>}
                                        {askHistory.length > 0 && (
                                            <div>
                                                <p className="mb-2 text-[11px] font-medium text-muted-foreground">Recent questions</p>
                                                <div className="space-y-1.5">
                                                    {askHistory.map((h, i) => (
                                                        <div key={`${h.at}-${i}`} className="flex flex-wrap items-center justify-between gap-2 border-b border-border pb-1 text-[11px] last:border-b-0 last:pb-0">
                                                            <span className="truncate text-muted-foreground" title={h.question}>{h.question}</span>
                                                            <span className="flex items-center gap-2 text-muted-foreground">
                                                                <span>{sourceLabel(h.source)}</span>
                                                                {h.source === "fabriciq" && h.transport && <span>{h.transport.toUpperCase()}</span>}
                                                                {h.fallbackReason && <span>fallback:{h.fallbackReason}</span>}
                                                                <span>{h.latencyMs}ms</span>
                                                                {h.cacheHit && <span>cached</span>}
                                                            </span>
                                                        </div>
                                                    ))}
                                                </div>
                                            </div>
                                        )}
                                    </div>
                                </details>
                            </div>
                        </div>
                    )}
                </section>
            </div>

            {reportModal && (
                <div className="fixed inset-0 z-[220] flex items-center justify-center bg-black/60 p-4" onClick={() => setReportModal(null)}>
                    <div role="dialog" aria-modal="true" aria-label="Mission report" className="flex max-h-[92vh] w-[min(94vw,720px)] flex-col overflow-hidden rounded-2xl border border-cyan-500/40 bg-card shadow-[0_24px_70px_rgba(0,0,0,0.7)]" onClick={(e) => e.stopPropagation()}>
                        <div className="relative border-b border-cyan-500/20 bg-gradient-to-br from-cyan-500/12 via-transparent to-transparent px-5 py-4">
                            <div className="flex items-start justify-between gap-3">
                                <div className="flex items-center gap-3">
                                    <span aria-hidden="true" className="flex h-11 w-11 items-center justify-center rounded-xl bg-cyan-500/15 text-2xl">📄</span>
                                    <div>
                                        <p className="text-[11px] uppercase tracking-[0.18em] text-primary">Guided mission report</p>
                                        <h2 className="text-lg font-semibold text-foreground">{reportModal.turbineId} · {reportModal.siteName}</h2>
                                    </div>
                                </div>
                                <button type="button" onClick={() => setReportModal(null)} className="rounded p-1 text-muted-foreground hover:bg-accent hover:text-foreground" aria-label="Close report">✕</button>
                            </div>
                            <div className="mt-3 flex flex-wrap gap-2 text-[11px]">
                                <span className={`rounded-full px-2.5 py-1 font-semibold ${reportModal.challengeVerdict === "ready" ? "bg-emerald-500/15 text-wind-healthy" : reportModal.challengeVerdict === "watch" ? "bg-amber-500/15 text-wind-warning" : "bg-rose-500/15 text-wind-alarm"}`}>{reportModal.challengeVerdict.toUpperCase()} · {reportModal.challengeScore}%</span>
                                <span className="rounded-full bg-secondary px-2.5 py-1 text-foreground">Dispatch quality {reportModal.dispatchQualityScore}%</span>
                                <span className="rounded-full bg-secondary px-2.5 py-1 text-foreground">{reportModal.stepCount} steps · {(reportModal.durationMs / 1000).toFixed(1)}s</span>
                            </div>
                        </div>
                        <div className="min-h-0 flex-1 space-y-4 overflow-y-auto px-5 py-4">
                            <div className="grid grid-cols-2 gap-2 sm:grid-cols-3">
                                {[
                                    { label: "Turbine", value: reportModal.turbineId },
                                    { label: "Site", value: reportModal.siteName },
                                    { label: "Component", value: reportModal.component },
                                    { label: "Priority", value: reportModal.priority },
                                    { label: "Responder", value: reportModal.responder },
                                    { label: "Outcome", value: reportModal.outcome },
                                ].map((s) => (
                                    <div key={s.label} className="rounded-lg border border-border bg-muted px-3 py-2">
                                        <p className="text-[10px] uppercase tracking-wide text-muted-foreground">{s.label}</p>
                                        <p className="mt-0.5 truncate text-sm font-medium text-foreground" title={s.value}>{s.value}</p>
                                    </div>
                                ))}
                            </div>
                            <div>
                                <p className="mb-2 text-xs font-semibold uppercase tracking-wide text-muted-foreground">Mission timeline</p>
                                <ol className="space-y-2">
                                    {reportModal.events.map((ev, i) => (
                                        <li key={`${ev.step}-${ev.at}-${i}`} className="flex gap-3">
                                            <span aria-hidden="true" className="mt-0.5 flex h-5 w-5 shrink-0 items-center justify-center rounded-full bg-cyan-500/20 text-[10px] font-semibold text-primary">{i + 1}</span>
                                            <div className="min-w-0">
                                                <p className="text-xs font-medium capitalize text-foreground">{ev.step}</p>
                                                {ev.detail && <p className="text-[11px] text-muted-foreground">{ev.detail}</p>}
                                                <p className="text-[10px] text-muted-foreground">{new Date(ev.at).toLocaleTimeString()}</p>
                                            </div>
                                        </li>
                                    ))}
                                </ol>
                            </div>
                        </div>
                        <div className="flex items-center justify-end gap-2 border-t border-border bg-card px-5 py-3">
                            <button type="button" onClick={() => setReportModal(null)} className="rounded-lg border border-input bg-secondary px-3 py-1.5 text-xs font-medium text-foreground hover:border-cyan-500/60 hover:text-primary">Close</button>
                            <button type="button" onClick={handleDownloadMissionReport} className="flex items-center gap-1.5 rounded-lg bg-primary px-3 py-1.5 text-xs font-semibold text-white hover:bg-primary/90"><span aria-hidden="true">⬇️</span>Download JSON</button>
                        </div>
                    </div>
                </div>
            )}

            {detailOpen && selected && (
                <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4" onClick={() => setDetailOpen(false)}>
                    <div className="w-full max-w-lg rounded-xl border border-border bg-card p-5 text-foreground shadow-[0_24px_70px_rgba(0,0,0,0.6)]" onClick={(e) => e.stopPropagation()}>
                        <div className="flex items-start justify-between">
                            <div>
                                <p className="text-[11px] uppercase tracking-wide text-primary">Turbine detail</p>
                                <h2 className="text-xl font-semibold">{selected.id}</h2>
                                <p className="text-sm text-muted-foreground">{selected.siteName} · {selected.latitude.toFixed(2)}, {selected.longitude.toFixed(2)}</p>
                            </div>
                            <button type="button" onClick={() => setDetailOpen(false)} className="rounded p-1 text-muted-foreground hover:bg-accent hover:text-foreground">✕</button>
                        </div>

                        <span
                            className="mt-2 inline-block rounded-full px-2 py-0.5 text-xs font-medium"
                            style={{ backgroundColor: `${STATUS_COLORS[selected.status]}22`, color: STATUS_TEXT_COLORS[selected.status] }}
                        >
                            {selected.status.toUpperCase()}
                        </span>

                        <dl className="mt-3 grid grid-cols-2 gap-x-6 gap-y-2 text-sm text-muted-foreground">
                            <div className="flex justify-between"><dt className="text-muted-foreground">Power</dt><dd>{selected.powerKw.toLocaleString()} kW</dd></div>
                            <div className="flex justify-between"><dt className="text-muted-foreground">Wind</dt><dd>{selected.windMs} m/s</dd></div>
                            <div className="flex justify-between"><dt className="text-muted-foreground">Nacelle temp</dt><dd>{selected.nacelleTempC} °C</dd></div>
                            <div className="flex justify-between"><dt className="text-muted-foreground">Vibration</dt><dd>{selected.vibrationMmS} mm/s</dd></div>
                        </dl>

                        <div className="mt-3">
                            <div className="mb-1 flex items-center justify-between gap-2">
                                <p className="text-xs text-muted-foreground">Power trend (live)</p>
                                <div className="flex overflow-hidden rounded border border-border text-[10px]">
                                    {HISTORY_WINDOWS.map((window) => (
                                        <button key={window} type="button" onClick={() => setHistoryWindow(window)} className={`px-2 py-1 ${historyWindow === window ? "bg-primary text-white" : "bg-card text-muted-foreground"}`}>
                                            {window}
                                        </button>
                                    ))}
                                </div>
                            </div>
                            <Sparkline values={powerHistory} color={STATUS_TEXT_COLORS[selected.status]} forecast={fc} />
                        </div>
                        <div className="mt-2 flex items-center justify-between rounded border border-cyan-900/60 bg-secondary px-3 py-1.5 text-xs">
                            <span className="text-muted-foreground">Forecast (+{forecastHorizon} ticks)</span>
                            <span className="font-semibold text-primary">{forecast.toLocaleString()} kW</span>
                        </div>

                        <div className="mt-4 flex gap-2">
                            <button type="button" onClick={() => { setView("operations"); setDetailOpen(false); }} className="flex-1 rounded bg-wind-healthy px-3 py-2 text-sm font-medium text-white hover:bg-wind-healthy/90">Open in Operations</button>
                            <button type="button" onClick={() => { setView("analytics"); setDetailOpen(false); }} className="flex-1 rounded bg-primary px-3 py-2 text-sm font-medium text-white hover:bg-primary/90">View analytics</button>
                        </div>
                    </div>
                </div>
            )}

            {techPopupOpen && techPopupResponder && (
                <div className="fixed inset-0 z-[200] flex items-center justify-center bg-black/75 p-4 backdrop-blur-sm" onClick={() => setTechPopupOpen(false)}>
                    <div className="flex w-[min(94vw,940px)] max-h-[92vh] flex-col overflow-hidden rounded-2xl border border-cyan-500/40 bg-card text-foreground shadow-[0_30px_90px_rgba(0,0,0,0.72)]" onClick={(e) => e.stopPropagation()}>
                        {/* Hero header */}
                        <div className="relative shrink-0 overflow-hidden">
                            <div className="pointer-events-none absolute inset-0 bg-[radial-gradient(circle_at_18%_-30%,rgba(6,182,212,0.38),transparent_58%),radial-gradient(circle_at_92%_130%,rgba(16,185,129,0.28),transparent_52%)]" />
                            <button type="button" onClick={() => setTechPopupOpen(false)} className="absolute right-3 top-3 z-10 rounded-full border border-input bg-card p-1.5 text-foreground hover:bg-accent" aria-label="Close">✕</button>
                            <div className="relative flex flex-col items-center gap-5 p-6 text-center sm:flex-row sm:items-center sm:text-left">
                                <div className="relative shrink-0">
                                    <div className="rounded-3xl bg-gradient-to-br from-cyan-400/70 via-cyan-300/30 to-emerald-400/50 p-[3px] shadow-[0_16px_40px_rgba(6,182,212,0.35)]">
                                        <img src={techPopupResponder.photo} alt={`${techPopupResponder.name} portrait`} className="h-36 w-36 rounded-3xl object-cover sm:h-40 sm:w-40" />
                                    </div>
                                    <span className={`absolute -bottom-1 right-2 flex items-center gap-1 rounded-full px-2 py-0.5 text-[10px] font-semibold shadow ${techPopupResponder.onCall ? "bg-emerald-100 text-wind-healthy" : "bg-secondary text-foreground"}`}>
                                        <span className="h-1.5 w-1.5 rounded-full bg-current" />{techPopupResponder.onCall ? "On-call" : "Standby"}
                                    </span>
                                </div>
                                <div className="min-w-0 flex-1">
                                    <p className="text-[11px] font-semibold uppercase tracking-[0.2em] text-primary">Technician Profile</p>
                                    <h3 className="mt-0.5 text-3xl font-bold leading-tight text-foreground">{techPopupResponder.name}</h3>
                                    <p className="mt-1 text-sm text-muted-foreground">{techPopupResponder.role}</p>
                                    <p className="text-xs text-muted-foreground">ETA {techPopupResponder.etaMin} min · {techPopupResponder.shift} shift · {techPopupResponder.currentLoad} active tasks</p>
                                    <div className="mt-3 flex flex-wrap justify-center gap-1.5 sm:justify-start">
                                        <span className="rounded-full bg-amber-500/15 px-2.5 py-0.5 text-[11px] font-medium text-wind-warning ring-1 ring-amber-500/30">{techPopupFocusComponent} focus</span>
                                        {techPopupResponder.skills.map((skill) => (
                                            <span key={`${techPopupResponder.id}-${skill}`} className="rounded-full bg-secondary px-2.5 py-0.5 text-[11px] text-foreground ring-1 ring-slate-600/50">{skill}</span>
                                        ))}
                                    </div>
                                </div>
                                <div className="shrink-0 rounded-2xl border border-cyan-500/30 bg-secondary/85 px-6 py-4 text-center">
                                    <p className="text-[10px] font-semibold uppercase tracking-wider text-muted-foreground">Match</p>
                                    <p className="text-4xl font-bold text-primary">{Math.round(techPopupResponder.score)}%</p>
                                    <p className="text-[10px] text-muted-foreground">AI-ranked</p>
                                </div>
                            </div>
                        </div>

                        {/* Body */}
                        <div className="min-h-0 flex-1 space-y-5 overflow-y-auto p-6 pt-2">
                            <div className="rounded-xl border border-cyan-500/20 bg-cyan-500/5 px-4 py-3 text-sm text-foreground">{incidentStory}</div>

                            <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
                                <div className="rounded-xl bg-secondary px-3 py-2.5"><p className="text-[10px] uppercase tracking-wide text-muted-foreground">ETA</p><p className="text-lg font-semibold text-foreground">{techPopupResponder.etaMin}<span className="text-xs text-muted-foreground"> min</span></p></div>
                                <div className="rounded-xl bg-secondary px-3 py-2.5"><p className="text-[10px] uppercase tracking-wide text-muted-foreground">Shift</p><p className="text-lg font-semibold capitalize text-foreground">{techPopupResponder.shift}</p></div>
                                <div className="rounded-xl bg-secondary px-3 py-2.5"><p className="text-[10px] uppercase tracking-wide text-muted-foreground">Active load</p><p className="text-lg font-semibold text-foreground">{techPopupResponder.currentLoad}</p></div>
                                <div className="rounded-xl bg-secondary px-3 py-2.5"><p className="text-[10px] uppercase tracking-wide text-muted-foreground">Coverage</p><p className="text-lg font-semibold text-foreground">{techPopupResponder.siteCoverage.length}<span className="text-xs text-muted-foreground"> sites</span></p></div>
                            </div>

                            <div>
                                <p className="mb-2 text-[11px] font-semibold uppercase tracking-wide text-muted-foreground">Skill confidence</p>
                                <div className="space-y-2">
                                    {(Object.entries(techPopupResponder.confidenceBySkill) as [string, number][]).map(([skill, conf]) => {
                                        const pct = Math.round(conf * 100);
                                        return (
                                            <div key={skill}>
                                                <div className="flex items-center justify-between text-xs text-muted-foreground"><span>{skill}</span><span className="font-semibold text-foreground">{pct}%</span></div>
                                                <div className="mt-1 h-2 rounded-full bg-accent"><div className="h-2 rounded-full bg-gradient-to-r from-cyan-500 to-emerald-400" style={{ width: `${pct}%` }} /></div>
                                            </div>
                                        );
                                    })}
                                </div>
                            </div>

                            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
                                <div>
                                    <p className="mb-2 text-[11px] font-semibold uppercase tracking-wide text-muted-foreground">Site coverage</p>
                                    <div className="flex flex-wrap gap-1.5">
                                        {techPopupResponder.siteCoverage.map((s) => (
                                            <span key={s} className="rounded-full bg-secondary px-2.5 py-0.5 text-[11px] text-foreground ring-1 ring-slate-600/50">{s}</span>
                                        ))}
                                    </div>
                                </div>
                                <div>
                                    <p className="mb-2 text-[11px] font-semibold uppercase tracking-wide text-muted-foreground">Why matched</p>
                                    <p className="text-xs leading-5 text-muted-foreground">{techPopupResponder.reason}</p>
                                </div>
                            </div>

                            <div>
                                <p className="mb-2 text-[11px] font-semibold uppercase tracking-wide text-muted-foreground">Field evidence</p>
                                <div className="grid grid-cols-2 gap-3">
                                    {matchingEvidence.map((ev) => {
                                        const active = techPopupEvidence?.id === ev.id || selectedEvidence?.id === ev.id;
                                        return (
                                            <button
                                                key={ev.id}
                                                type="button"
                                                onClick={() => setSelectedEvidenceId(ev.id)}
                                                className={`overflow-hidden rounded-xl border text-left transition-all duration-200 ${active ? "border-cyan-500 ring-2 ring-cyan-500/40" : "border-border hover:border-slate-500"}`}
                                            >
                                                <img src={ev.image} alt={ev.label} className="h-24 w-full object-cover" />
                                                <div className="px-2.5 py-1.5">
                                                    <p className="truncate text-xs font-medium text-foreground" title={ev.label}>{ev.label}</p>
                                                    <p className="text-[10px] uppercase tracking-wide text-muted-foreground">{ev.component} asset</p>
                                                </div>
                                            </button>
                                        );
                                    })}
                                </div>
                            </div>
                        </div>

                        {/* Sticky actions */}
                        <div className="flex shrink-0 gap-3 border-t border-border bg-muted p-4">
                            <button type="button" onClick={() => {
                                setView("operations");
                                setTechPopupOpen(false);
                                setSelectedId(selected.id);
                                void handleDispatchResponder(techPopupResponder);
                            }} className="flex-1 rounded-xl bg-primary px-4 py-3 text-sm font-semibold text-white shadow-[0_12px_30px_rgba(6,182,212,0.4)] transition-all duration-200 hover:-translate-y-[1px] hover:bg-primary/90">
                                🚀 Dispatch now
                            </button>
                            <button type="button" onClick={() => {
                                setView("operations");
                                setTechPopupOpen(false);
                                void handleCloseLoop();
                            }} className="flex-1 rounded-xl border border-emerald-600/60 bg-emerald-100 px-4 py-3 text-sm font-semibold text-wind-healthy transition-all duration-200 hover:bg-emerald-200">
                                ✓ Close the loop
                            </button>
                        </div>
                    </div>
                </div>
            )}
        </main>
    );
}

export default App;
