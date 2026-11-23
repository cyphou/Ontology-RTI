//-----------------------------------------------------------------------
// <copyright company="Microsoft Corporation">
//        Copyright (c) Microsoft Corporation.  All rights reserved.
//        Licensed under the MIT license. See LICENSE file in the project root for full license information.
// </copyright>
//-----------------------------------------------------------------------

import { describe, it, expect, afterEach, vi } from "vitest";
import { askFabricIQ, forecastDetail, anomalyScore, parseHash, newlyAlarmed, sourceLabel, signalState, deriveTurbineStatus, thresholdRows, formatBand, donutSegments, applyThresholdOverrides, clearThresholdOverrides, summarizeSites, forecastEscalation, simulateScenario, derivePriority, recommendComponent, recommendComponentStable, TWIN_COMPONENT_DEVICES, getTwinDeviceLabel, twinDeviceSeeds, mergeTwinDeviceGraph, formatVec, normalizeDraft } from "@/App";
import { classifyAskIntent, normalizeAskQuestion } from "@/services/ask-routing.service";
import * as ontologyData from "@/services/ontology-data.service";

type TurbineLike = Parameters<typeof anomalyScore>[0];

function turbine(nacelleTempC: number, vibrationMmS: number): TurbineLike {
    return {
        id: "SITE-TX-WT-01",
        siteId: "SITE-TX",
        siteName: "Panhandle Ridge",
        latitude: 0,
        longitude: 0,
        powerKw: 1000,
        windMs: 12,
        nacelleTempC,
        vibrationMmS,
        status: "healthy",
    } as TurbineLike;
}

describe("forecastDetail", () => {
    it("returns the last value with zero confidence when history is too short", () => {
        const r = forecastDetail([500, 520], 5);
        expect(r.value).toBe(520);
        expect(r.confidence).toBe(0);
        expect(r.lo).toBe(520);
        expect(r.hi).toBe(520);
    });

    it("extrapolates an upward linear trend", () => {
        const r = forecastDetail([100, 200, 300, 400, 500], 1);
        expect(r.value).toBe(600);
        expect(r.confidence).toBe(100);
    });

    it("keeps lo <= value <= hi and widens the band with horizon", () => {
        const history = [100, 180, 260, 300, 420, 470];
        const near = forecastDetail(history, 3);
        const far = forecastDetail(history, 12);
        expect(near.lo).toBeLessThanOrEqual(near.value);
        expect(near.value).toBeLessThanOrEqual(near.hi);
        expect(far.hi - far.lo).toBeGreaterThanOrEqual(near.hi - near.lo);
    });

    it("never forecasts a negative value", () => {
        const r = forecastDetail([500, 400, 300, 200, 100], 20);
        expect(r.value).toBeGreaterThanOrEqual(0);
        expect(r.lo).toBeGreaterThanOrEqual(0);
    });
});

describe("anomalyScore", () => {
    it("is zero for nominal temperature and vibration", () => {
        expect(anomalyScore(turbine(55, 3))).toBe(0);
    });

    it("is clamped to 1 at extreme readings", () => {
        expect(anomalyScore(turbine(120, 20))).toBe(1);
    });

    it("rises as readings approach thresholds", () => {
        expect(anomalyScore(turbine(75, 4))).toBeGreaterThan(anomalyScore(turbine(65, 4)));
    });
});

describe("newlyAlarmed", () => {
    it("flags only turbines that crossed from non-alarm into alarm", () => {
        const prev = { A: "healthy" as const, B: "alarm" as const, C: "warning" as const };
        const ids = newlyAlarmed(prev, [
            { id: "A", status: "alarm" },
            { id: "B", status: "alarm" },
            { id: "C", status: "warning" },
        ]);
        expect(ids).toEqual(["A"]);
    });

    it("treats a turbine with no prior status as a new alarm", () => {
        expect(newlyAlarmed({}, [{ id: "Z", status: "alarm" }])).toEqual(["Z"]);
    });

    it("returns nothing when no turbine is alarming", () => {
        expect(newlyAlarmed({ A: "alarm" }, [{ id: "A", status: "healthy" }])).toEqual([]);
    });
});

describe("parseHash", () => {
    it("returns the view and decoded turbine id from a valid hash", () => {
        window.location.hash = "#/twin/SITE-TX-WT-01";
        expect(parseHash()).toEqual({ view: "twin", selectedId: "SITE-TX-WT-01" });
    });

    it("ignores unknown views", () => {
        window.location.hash = "#/bogus/SITE-TX-WT-01";
        expect(parseHash().view).toBeUndefined();
    });

    it("returns undefined fields for an empty hash", () => {
        window.location.hash = "";
        expect(parseHash()).toEqual({ view: undefined, selectedId: undefined });
    });
});

describe("Wind Fabric IQ routing", () => {
    afterEach(() => {
        vi.unstubAllEnvs();
        vi.unstubAllGlobals();
        vi.restoreAllMocks();
    });

    it("uses the Power BI gateway and sends only the question with caller credentials", async () => {
        vi.stubEnv("VITE_FABRIC_IQ_URL", "/api/fabric-iq/wind");
        const fetchMock = vi.fn().mockResolvedValue(Response.json({
            answer: "Average capacity factor was 31%.",
            evidence: [" Wind fleet model ", null],
        }));
        vi.stubGlobal("fetch", fetchMock);
        const question = "What is the average capacity factor by wind farm?";
        const result = await askFabricIQ(question, { telemetry: [turbine(75, 4)] });
        expect(result).toMatchObject({
            source: "powerbi-iq",
            summary: "Average capacity factor was 31%.",
            evidence: ["Wind fleet model"],
        });
        expect(fetchMock).toHaveBeenCalledExactlyOnceWith("/api/fabric-iq/wind", expect.objectContaining({
            method: "POST",
            credentials: "include",
            body: JSON.stringify({ question }),
        }));
    });

    it("keeps live operator triage on the dashboard instead of sending it to the gateway", async () => {
        vi.stubEnv("VITE_FABRIC_IQ_URL", "/api/fabric-iq/wind");
        const fetchMock = vi.fn();
        vi.stubGlobal("fetch", fetchMock);
        expect(await askFabricIQ("Any turbines in alarm?", { telemetry: [turbine(75, 4)] }))
            .toMatchObject({ source: "local", fallbackReason: "ops-fastpath" });
        expect(fetchMock).not.toHaveBeenCalled();
    });

    it("routes an explicit Fabric IQ question to the gateway even for operational intents", async () => {
        vi.stubEnv("VITE_FABRIC_IQ_URL", "/api/fabric-iq/wind");
        const fetchMock = vi.fn().mockResolvedValue(Response.json({ answer: "Report answer" }));
        vi.stubGlobal("fetch", fetchMock);
        const result = await askFabricIQ("Any turbines in alarm?", {}, { source: "fabric-iq" });
        expect(result).toMatchObject({ source: "powerbi-iq", summary: "Report answer" });
        expect(fetchMock).toHaveBeenCalledOnce();
    });

    it("sends a Work IQ question only to its chosen gateway without telemetry", async () => {
        vi.stubEnv("VITE_FABRIC_IQ_URL", "/api/fabric-iq/wind");
        vi.stubEnv("VITE_WORK_IQ_URL", "/api/work-iq/wind");
        const fetchMock = vi.fn().mockResolvedValue(Response.json({ answer: "Meeting summary", evidence: ["meeting"] }));
        vi.stubGlobal("fetch", fetchMock);
        const result = await askFabricIQ("  Summarize my meetings  ", { telemetry: [turbine(75, 4)] }, { source: "work-iq" });
        expect(result).toMatchObject({ source: "work-iq", summary: "Meeting summary", evidence: ["meeting"] });
        expect(sourceLabel(result.source)).toBe("Work IQ · Microsoft 365");
        expect(fetchMock).toHaveBeenCalledExactlyOnceWith("/api/work-iq/wind", expect.objectContaining({
            credentials: "include",
            body: JSON.stringify({ question: "Summarize my meetings" }),
        }));
    });

    it("reports selected gateway failures instead of returning a fallback", async () => {
        vi.stubEnv("VITE_WORK_IQ_URL", "");
        const fetchMock = vi.fn().mockResolvedValue(new Response(null, { status: 403 }));
        vi.stubGlobal("fetch", fetchMock);
        await expect(askFabricIQ("My meetings", {}, { source: "work-iq" })).rejects.toThrow("Work IQ gateway is not configured");
        vi.stubEnv("VITE_WORK_IQ_URL", "/api/work-iq/wind");
        await expect(askFabricIQ("My meetings", {}, { source: "work-iq" })).rejects.toThrow("Work IQ gateway returned HTTP 403");
        await expect(askFabricIQ("My meetings", {}, { source: "work-iq", localOnly: true })).rejects.toThrow("unavailable in local demo mode");
        expect(fetchMock).toHaveBeenCalledOnce();
    });

    it("does not label a rejected remote request as a Power BI answer", async () => {
        vi.stubEnv("VITE_FABRIC_IQ_URL", "/api/fabric-iq/wind");
        vi.stubGlobal("fetch", vi.fn().mockImplementation(async () => new Response(null, { status: 403 })));
        const result = await askFabricIQ("Compare maintenance events by wind farm.", {});
        expect(result.source).not.toBe("powerbi-iq");
        expect(result.fallbackReason).toBe("fabric-iq-unavailable");
    });

    it("identifies Rayfin app data as an operational fallback rather than Fabric IQ or an ontology", async () => {
        vi.stubEnv("VITE_FABRIC_IQ_URL", "");
        vi.stubEnv("VITE_DATA_AGENT_URL", "");
        vi.spyOn(ontologyData, "askOntology").mockResolvedValue({
            summary: "One dispatch note on record.",
            queryText: "Rayfin data API",
        });

        const result = await askFabricIQ("Compare maintenance events by wind farm.", {});
        expect(result).toMatchObject({
            source: "ontology",
            evidence: ["routing: Rayfin app data"],
        });
        expect(sourceLabel(result.source)).toBe("Rayfin operational fallback");
    });

    it("keeps the existing telemetry limit for requests to the legacy Data Agent", async () => {
        vi.stubEnv("VITE_FABRIC_IQ_URL", "");
        vi.stubEnv("VITE_DATA_AGENT_URL", "/api/data-agent/wind");
        vi.stubEnv("VITE_DATA_AGENT_MODE", "legacy");
        vi.stubEnv("VITE_DATA_AGENT_AUTH_SCHEME", "none");
        const fetchMock = vi.fn(async (_url: string, init: RequestInit) => {
            const body = JSON.parse(String(init.body));
            expect(body.context.telemetry).toHaveLength(24);
            return Response.json({ answer: "Data Agent answer" });
        });
        vi.stubGlobal("fetch", fetchMock);
        const telemetry = Array.from({ length: 31 }, () => turbine(75, 4));

        const result = await askFabricIQ("Compare maintenance events by wind farm.", { telemetry });
        expect(result).toMatchObject({ source: "fabriciq", summary: "Data Agent answer" });
        expect(fetchMock).toHaveBeenCalledOnce();
    });

    it("keeps explicit local preview answers offline even when gateways are configured", async () => {
        vi.stubEnv("VITE_FABRIC_IQ_URL", "/api/fabric-iq/wind");
        vi.stubEnv("VITE_DATA_AGENT_URL", "/api/data-agent/wind");
        const fetchMock = vi.fn();
        vi.stubGlobal("fetch", fetchMock);
        const result = await askFabricIQ("Compare maintenance events by wind farm.", {
            telemetry: [turbine(75, 4)],
        }, { localOnly: true });

        expect(result).toMatchObject({
            source: "local",
            fallbackReason: "local-demo",
            queryText: "Deterministic local demo engine",
        });
        expect(result.evidence).toContain("no Fabric or Data Agent request sent");
        expect(fetchMock).not.toHaveBeenCalled();
    });
});

describe("sourceLabel", () => {
    it("labels a live Data Agent answer", () => {
        expect(sourceLabel("fabriciq")).toMatch(/Data Agent/i);
    });

    it("labels an offline local answer", () => {
        expect(sourceLabel("local")).toMatch(/offline/i);
    });
});

describe("normalizeAskQuestion", () => {
    it("trims and collapses whitespace", () => {
        expect(normalizeAskQuestion("  Which   site has  alarms?  ")).toBe("which site has alarms?");
    });
});

describe("classifyAskIntent", () => {
    it("routes operational triage prompts to fastpath", () => {
        expect(classifyAskIntent("Any turbines in alarm right now?")).toBe("ops-fastpath");
        expect(classifyAskIntent("What is the hottest nacelle?")).toBe("ops-fastpath");
    });

    it("routes analytical prompts to analytics", () => {
        expect(classifyAskIntent("Show output trend over time by site")).toBe("analytics");
        expect(classifyAskIntent("Compare last 24 hour average by country")).toBe("analytics");
    });

    it("keeps ambiguous prompts in hybrid mode", () => {
        expect(classifyAskIntent("Why is SITE-TX-WT-01 underperforming?")).toBe("hybrid");
    });
});

describe("forecastEscalation", () => {
    it("treats short histories as stable", () => {
        expect(forecastEscalation([])).toMatchObject({ direction: "stable", etaToAlarmTicks: null });
        expect(forecastEscalation([0.4, 0.5])).toMatchObject({ direction: "stable", etaToAlarmTicks: null });
    });

    it("flags a rising trend and projects ticks to alarm", () => {
        const f = forecastEscalation([0.2, 0.4, 0.6, 0.8]);
        expect(f.direction).toBe("rising");
        expect(f.slopePerTick).toBeCloseTo(0.2, 3);
        expect(f.etaToAlarmTicks).toBe(1);
    });

    it("flags a falling trend with no ETA", () => {
        const f = forecastEscalation([0.9, 0.7, 0.5, 0.3]);
        expect(f.direction).toBe("falling");
        expect(f.etaToAlarmTicks).toBeNull();
    });

    it("treats a flat trend as stable", () => {
        expect(forecastEscalation([0.5, 0.5, 0.5, 0.5]).direction).toBe("stable");
    });
});

describe("derivePriority", () => {
    it("escalates to P1 on high severity or imminent alarm", () => {
        expect(derivePriority(0.8, null)).toBe("P1");
        expect(derivePriority(0.2, 2)).toBe("P1");
    });

    it("uses P2 for moderate severity or a near-term ETA", () => {
        expect(derivePriority(0.55, null)).toBe("P2");
        expect(derivePriority(0.1, 6)).toBe("P2");
    });

    it("defaults to P3 when calm and not trending up", () => {
        expect(derivePriority(0.2, null)).toBe("P3");
    });
});

describe("recommendComponent", () => {
    it("points at the gearbox when vibration dominates", () => {
        expect(recommendComponent(60, 9)).toBe("Gearbox");
    });

    it("points at the generator when thermal load dominates", () => {
        expect(recommendComponent(95, 3)).toBe("Generator");
    });
});

describe("recommendComponentStable", () => {
    it("matches the raw recommendation when there is no previous value", () => {
        expect(recommendComponentStable(60, 9, null)).toBe(recommendComponent(60, 9));
        expect(recommendComponentStable(95, 3, undefined)).toBe(recommendComponent(95, 3));
    });

    it("keeps the previous component when severities are within the margin (hysteresis)", () => {
        // Near-equal severities: raw would flip, but the previous choice is retained.
        expect(recommendComponentStable(75, 6, "Generator")).toBe("Generator");
        expect(recommendComponentStable(75, 6, "Gearbox")).toBe("Gearbox");
    });

    it("switches when the other signal leads by more than the margin", () => {
        expect(recommendComponentStable(60, 12, "Generator")).toBe("Gearbox");
        expect(recommendComponentStable(120, 3, "Gearbox")).toBe("Generator");
    });
});

describe("twin component graph", () => {
    it("exposes two child devices under each component", () => {
        expect(TWIN_COMPONENT_DEVICES.rotor).toHaveLength(2);
        expect(TWIN_COMPONENT_DEVICES.nacelle).toHaveLength(2);
        expect(TWIN_COMPONENT_DEVICES.drivetrain).toHaveLength(2);
        expect(TWIN_COMPONENT_DEVICES.base).toHaveLength(2);
    });

    it("returns stable device labels for the graph layer", () => {
        expect(getTwinDeviceLabel("rotor", "rotor.pitch-control")).toBe("Pitch control");
        expect(getTwinDeviceLabel("nacelle", "nacelle.converter")).toBe("Power converter");
    });

    it("generates backend seed rows for every device", () => {
        const seeds = twinDeviceSeeds(TWIN_COMPONENT_DEVICES);
        expect(seeds).toHaveLength(8);
        expect(seeds[0]).toMatchObject({ deviceKey: "rotor.pitch-control", component: "rotor" });
    });

    it("merges backend rows over fallback and preserves runtime value/status logic", () => {
        const seed = twinDeviceSeeds(TWIN_COMPONENT_DEVICES).find((r) => r.deviceKey === "rotor.pitch-control");
        if (!seed) {
            throw new Error("missing expected seed");
        }
        const merged = mergeTwinDeviceGraph([{ ...seed, label: "Pitch control v2" }], TWIN_COMPONENT_DEVICES);
        expect(merged.rotor[0].label).toBe("Pitch control v2");
        const status = merged.rotor[0].status({
            id: "T1",
            siteId: "S1",
            siteName: "S",
            latitude: 0,
            longitude: 0,
            x: 0,
            z: 0,
            powerKw: 1000,
            windMs: 20,
            nacelleTempC: 60,
            vibrationMmS: 3,
            status: "healthy",
        });
        expect(["healthy", "warning", "alarm"]).toContain(status);
    });
});

describe("simulateScenario", () => {
    it("applies curtailment to projected output", () => {
        const r = simulateScenario({ baselineKw: 1000, curtailmentPct: 25, downtimeTicks: 0, horizonTicks: 10 });
        expect(r.projectedKw).toBe(750);
        expect(r.runningTicks).toBe(10);
        expect(r.energyDeltaKwt).toBe(750 * 10 - 1000 * 10);
    });

    it("models a maintenance window as offline ticks", () => {
        const r = simulateScenario({ baselineKw: 1000, curtailmentPct: 0, downtimeTicks: 4, horizonTicks: 10 });
        expect(r.runningTicks).toBe(6);
        expect(r.energyScenarioKwt).toBe(1000 * 6);
        expect(r.energyDeltaKwt).toBe(1000 * 6 - 1000 * 10);
    });

    it("clamps inputs and caps downtime at the horizon", () => {
        const r = simulateScenario({ baselineKw: -50, curtailmentPct: 150, downtimeTicks: 20, horizonTicks: 8 });
        expect(r.projectedKw).toBe(0);
        expect(r.runningTicks).toBe(0);
        expect(r.energyDeltaKwt).toBe(0);
    });
});

describe("twin graph admin helpers", () => {
    it("formats vectors for editor inputs", () => {
        expect(formatVec([1, 2.34567, -0.25])).toBe("1, 2.346, -0.25");
    });

    it("normalizes twin draft values and clamps zoom/sort", () => {
        const normalized = normalizeDraft(
            {
                label: " Generator  ",
                property: " TempC ",
                unit: " °C ",
                note: "   ",
                zoom: "99",
                sortOrder: "-4",
                anchor: "1,2,3",
                lookAt: "4, 5, 6",
                offset: "bad value",
            },
            {
                zoom: 0.6,
                sortOrder: 3,
                anchor: [0, 0, 0],
                lookAt: [0, 0, 0],
                offset: [7, 8, 9],
            },
        );
        expect(normalized.label).toBe("Generator");
        expect(normalized.property).toBe("TempC");
        expect(normalized.unit).toBe("°C");
        expect(normalized.note).toBe("No note provided.");
        expect(normalized.zoom).toBe(2);
        expect(normalized.sortOrder).toBe(0);
        expect(normalized.anchor).toEqual([1, 2, 3]);
        expect(normalized.lookAt).toEqual([4, 5, 6]);
        expect(normalized.offset).toEqual([7, 8, 9]);
    });
});

describe("summarizeSites", () => {
    const turbines = [
        { siteId: "A", status: "healthy" as const, powerKw: 1000, windMs: 10, nacelleTempC: 50, vibrationMmS: 3 },
        { siteId: "A", status: "alarm" as const, powerKw: 500, windMs: 12, nacelleTempC: 90, vibrationMmS: 9 },
        { siteId: "B", status: "warning" as const, powerKw: 800, windMs: 8, nacelleTempC: 70, vibrationMmS: 5 },
    ];
    const sites = [
        { id: "A", name: "Alpha", capacityMw: 1 },
        { id: "B", name: "Bravo", capacityMw: 2 },
        { id: "C", name: "Charlie", capacityMw: 3 },
    ];

    it("rolls turbines into per-site totals and health counts", () => {
        const [a, b, c] = summarizeSites(turbines, sites);
        expect(a).toMatchObject({ id: "A", turbineCount: 2, totalKw: 1500, alarms: 1, warnings: 0, healthy: 1 });
        expect(b).toMatchObject({ id: "B", turbineCount: 1, totalKw: 800, alarms: 0, warnings: 1, healthy: 0 });
        expect(c).toMatchObject({ id: "C", turbineCount: 0, totalKw: 0, alarms: 0, warnings: 0, healthy: 0 });
    });

    it("computes capacity factor against rated MW and zero-safe empty sites", () => {
        const [a, , c] = summarizeSites(turbines, sites);
        // rated = 1 MW * 2 turbines = 2 MW; output 1.5 MW => 75%.
        expect(a.ratedMw).toBe(2);
        expect(a.capacityFactor).toBeCloseTo(75, 5);
        expect(c.capacityFactor).toBe(0);
    });

    it("averages signal readings per site", () => {
        const [a] = summarizeSites(turbines, sites);
        expect(a.avgWindMs).toBeCloseTo(11, 5);
        expect(a.avgNacelleTempC).toBeCloseTo(70, 5);
        expect(a.avgVibrationMmS).toBeCloseTo(6, 5);
    });
});

describe("signalState", () => {
    it("bands nacelle temperature into healthy/warning/alarm", () => {
        expect(signalState("temp", 50)).toBe("healthy");
        expect(signalState("temp", 70)).toBe("warning");
        expect(signalState("temp", 85)).toBe("alarm");
    });

    it("bands vibration into healthy/warning/alarm", () => {
        expect(signalState("vibration", 3)).toBe("healthy");
        expect(signalState("vibration", 6)).toBe("warning");
        expect(signalState("vibration", 8)).toBe("alarm");
    });

    it("treats power as informational (always healthy) but bands wind by speed", () => {
        expect(signalState("power", 9999)).toBe("healthy");
        expect(signalState("wind", 10)).toBe("healthy");
        expect(signalState("wind", 18)).toBe("warning");
        expect(signalState("wind", 25)).toBe("alarm");
    });
});

describe("deriveTurbineStatus", () => {
    it("is healthy when temp and vibration are nominal", () => {
        expect(deriveTurbineStatus(50, 3)).toBe("healthy");
    });

    it("escalates to the worst band across health signals", () => {
        expect(deriveTurbineStatus(70, 3)).toBe("warning");
        expect(deriveTurbineStatus(85, 3)).toBe("alarm");
        expect(deriveTurbineStatus(50, 9)).toBe("alarm");
    });
});

describe("thresholdRows", () => {
    it("flattens every signal into an ontology-grounded threshold row", () => {
        const rows = thresholdRows();
        expect(rows.map((r) => r.signalKey)).toEqual(["power", "wind", "temp", "vibration"]);
    });

    it("carries the ontology property, unit and bands for a health signal", () => {
        const temp = thresholdRows().find((r) => r.signalKey === "temp");
        expect(temp).toMatchObject({
            ontologyProperty: "GeneratorTempC",
            unit: "\u00b0C",
            warn: 67,
            alarm: 79,
            governsHealth: true,
        });
    });

    it("marks power as informational (unbanded) and not health-governing", () => {
        const power = thresholdRows().find((r) => r.signalKey === "power");
        expect(power?.governsHealth).toBe(false);
        expect(Number.isFinite(power?.alarm ?? Infinity)).toBe(false);
    });
});

describe("ontology-driven threshold overrides", () => {
    afterEach(() => {
        clearThresholdOverrides();
    });

    it("adopts a valid backend band and drives classification at runtime", () => {
        // Default nacelle-temp band is warn 67 / alarm 79 — 55°C is nominal by default.
        expect(signalState("temp", 55)).toBe("healthy");
        const applied = applyThresholdOverrides([
            { signalKey: "temp", ontologyProperty: "GeneratorTempC", unit: "\u00b0C", warn: 40, alarm: 50, governsHealth: true },
        ]);
        expect(applied).toBe(1);
        expect(signalState("temp", 55)).toBe("alarm");
        expect(signalState("temp", 45)).toBe("warning");
    });

    it("surfaces overridden bands through thresholdRows and derived status", () => {
        applyThresholdOverrides([
            { signalKey: "vibration", ontologyProperty: "VibrationMmS", unit: "mm/s", warn: 2, alarm: 3, governsHealth: true },
        ]);
        const vib = thresholdRows().find((r) => r.signalKey === "vibration");
        expect(vib).toMatchObject({ warn: 2, alarm: 3 });
        // 4 mm/s was healthy by default (warn 4), now alarms under the tighter band.
        expect(deriveTurbineStatus(50, 4)).toBe("alarm");
    });

    it("ignores malformed rows (unknown key, inverted or negative bands)", () => {
        const applied = applyThresholdOverrides([
            { signalKey: "bogus", ontologyProperty: "X", unit: "", warn: 1, alarm: 2, governsHealth: false },
            { signalKey: "temp", ontologyProperty: "GeneratorTempC", unit: "\u00b0C", warn: 90, alarm: 70, governsHealth: true },
            { signalKey: "vibration", ontologyProperty: "VibrationMmS", unit: "mm/s", warn: -1, alarm: 5, governsHealth: true },
        ]);
        expect(applied).toBe(0);
        // Defaults intact: temp alarm stays 79, vibration warn stays 4.
        expect(signalState("temp", 85)).toBe("alarm");
        expect(signalState("temp", 55)).toBe("healthy");
        expect(signalState("vibration", 3)).toBe("healthy");
    });

    it("clearThresholdOverrides restores the compiled-in defaults", () => {
        applyThresholdOverrides([
            { signalKey: "temp", ontologyProperty: "GeneratorTempC", unit: "\u00b0C", warn: 40, alarm: 50, governsHealth: true },
        ]);
        expect(signalState("temp", 55)).toBe("alarm");
        clearThresholdOverrides();
        expect(signalState("temp", 55)).toBe("healthy");
        expect(thresholdRows().find((r) => r.signalKey === "temp")).toMatchObject({ warn: 67, alarm: 79 });
    });
});

describe("formatBand", () => {
    it("renders the warn and alarm limits for a banded signal", () => {
        expect(formatBand({ warn: 67, alarm: 79, unit: "\u00b0C" })).toBe("warn \u2265 67\u00b0C \u00b7 alarm \u2265 79\u00b0C");
    });

    it("labels an unbanded signal as informational", () => {
        expect(formatBand({ warn: Infinity, alarm: Infinity, unit: "kW" })).toBe("informational");
    });
});

describe("donutSegments", () => {
    it("returns cumulative fractions that sum to 1", () => {
        const segs = donutSegments([
            { label: "A", value: 30, color: "#1" },
            { label: "B", value: 10, color: "#2" },
            { label: "C", value: 10, color: "#3" },
        ]);
        expect(segs.map((s) => s.fraction)).toEqual([0.6, 0.2, 0.2]);
        expect(segs.map((s) => s.offset)).toEqual([0, 0.6, 0.8]);
        expect(segs.reduce((sum, s) => sum + s.fraction, 0)).toBeCloseTo(1, 10);
    });

    it("returns no segments when every value is zero or negative", () => {
        expect(donutSegments([{ label: "A", value: 0, color: "#1" }, { label: "B", value: -5, color: "#2" }])).toEqual([]);
    });

    it("ignores negative values when computing fractions", () => {
        const segs = donutSegments([
            { label: "A", value: 75, color: "#1" },
            { label: "B", value: 25, color: "#2" },
            { label: "C", value: -100, color: "#3" },
        ]);
        expect(segs[0].fraction).toBeCloseTo(0.75, 10);
        expect(segs[2].fraction).toBe(0);
    });
});
