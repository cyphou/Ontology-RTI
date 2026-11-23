//-----------------------------------------------------------------------
// <copyright company="Microsoft Corporation">
//        Copyright (c) Microsoft Corporation.  All rights reserved.
//        Licensed under the MIT license. See LICENSE file in the project root for full license information.
// </copyright>
//-----------------------------------------------------------------------

import { describe, it, expect, afterEach, vi } from "vitest";
import { askFabricIQ } from "@/App";
import { forecastDetail, anomalyScore, parseHash, newlyAlarmed, sourceLabel, signalState, derivePlantStatus, thresholdRows, formatBand, donutSegments, applyThresholdOverrides, clearThresholdOverrides, summarizeSites, forecastEscalation, simulateScenario, derivePriority, recommendComponent, recommendComponentStable, currentShiftByHour } from "@/App";
import { classifyAskIntent, normalizeAskQuestion } from "@/services/ask-routing.service";

type TurbineLike = Parameters<typeof anomalyScore>[0];

function plant(moduleTempC: number, inverterLoadPct: number): TurbineLike {
    return {
        id: "JAMNAGAR-U-01",
        siteId: "JAMNAGAR",
        siteName: "Jamnagar",
        latitude: 0,
        longitude: 0,
        powerKw: 120,
        irradianceWm2: 150,
        moduleTempC,
        inverterLoadPct,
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
    it("is zero for nominal unit temperature and utilization", () => {
        expect(anomalyScore(plant(350, 70))).toBe(0);
    });

    it("is clamped to 1 at extreme readings", () => {
        expect(anomalyScore(plant(500, 100))).toBe(1);
    });

    it("rises as readings approach thresholds", () => {
        expect(anomalyScore(plant(410, 70))).toBeGreaterThan(anomalyScore(plant(390, 70)));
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

describe("sourceLabel", () => {
    it("labels a live Data Agent answer", () => {
        expect(sourceLabel("data-agent")).toMatch(/Data Agent/i);
        expect(sourceLabel("power-bi-fabric-iq")).toBe("Power BI Fabric IQ");
    });

    it("labels an ontology-grounded answer", () => {
        expect(sourceLabel("ontology")).toMatch(/Ontology/i);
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
        expect(classifyAskIntent("Any units in alarm right now?")).toBe("ops-fastpath");
        expect(classifyAskIntent("What is the hottest unit temperature?")).toBe("ops-fastpath");
    });

    describe("Ask IQ gateway routing", () => {
        const url = "https://iq.example.test/ask";
        const question = "Any units in alarm right now?";
        afterEach(() => vi.unstubAllGlobals());

        it("prioritizes the gateway even over the local fast path and sends only the question", async () => {
            const fetchMock = vi.fn().mockResolvedValue(new Response(JSON.stringify({ answer: "One unit" })));
            vi.stubGlobal("fetch", fetchMock);
            expect(await askFabricIQ(question, { telemetry: [plant(40, 80)] }, url)).toMatchObject({
                source: "power-bi-fabric-iq", summary: "One unit", evidence: [],
            });
            expect(fetchMock).toHaveBeenCalledExactlyOnceWith(url, expect.objectContaining({
                method: "POST", credentials: "include", body: JSON.stringify({ question }),
            }));
        });

        it("uses the legacy local fast path with no gateway and labels fallback after a gateway error", async () => {
            const fetchMock = vi.fn().mockResolvedValue(new Response(null, { status: 503 }));
            vi.stubGlobal("fetch", fetchMock);
            expect(await askFabricIQ(question, {}, "")).toMatchObject({ source: "local", fallbackReason: "ops-fastpath" });
            expect(fetchMock).not.toHaveBeenCalled();
            expect(await askFabricIQ(question, {}, url)).toMatchObject({
                source: "local", fallbackReason: "Power BI Fabric IQ gateway failed; ops-fastpath",
            });
        });
    });

    it("routes analytical prompts to analytics", () => {
        expect(classifyAskIntent("Show output trend over time by site")).toBe("analytics");
        expect(classifyAskIntent("Compare last 24 hour average by region")).toBe("analytics");
    });

    it("keeps ambiguous prompts in hybrid mode", () => {
        expect(classifyAskIntent("Why is JAMNAGAR-U-01 underperforming?")).toBe("hybrid");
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

describe("simulateScenario", () => {
    it("applies turndown to projected throughput", () => {
        const r = simulateScenario({ baselineKw: 1000, curtailmentPct: 25, downtimeTicks: 0, horizonTicks: 10 });
        expect(r.projectedKw).toBe(750);
        expect(r.runningTicks).toBe(10);
        expect(r.energyDeltaKwt).toBe(750 * 10 - 1000 * 10);
    });

    it("models a maintenance window as offline ticks", () => {
        const r = simulateScenario({ baselineKw: 1000, curtailmentPct: 0, downtimeTicks: 4, horizonTicks: 10 });
        expect(r.runningTicks).toBe(6);
        expect(r.energyScenarioKwt).toBe(1000 * 6);
    });

    it("clamps inputs and caps downtime at the horizon", () => {
        const r = simulateScenario({ baselineKw: -50, curtailmentPct: 150, downtimeTicks: 20, horizonTicks: 8 });
        expect(r.projectedKw).toBe(0);
        expect(r.runningTicks).toBe(0);
        expect(r.energyDeltaKwt).toBe(0);
    });
});

describe("summarizeSites", () => {
    const units = [
        { siteId: "A", status: "healthy" as const, powerKw: 600, irradianceWm2: 620, moduleTempC: 350, inverterLoadPct: 70 },
        { siteId: "A", status: "alarm" as const, powerKw: 400, irradianceWm2: 420, moduleTempC: 440, inverterLoadPct: 98 },
        { siteId: "B", status: "warning" as const, powerKw: 800, irradianceWm2: 500, moduleTempC: 400, inverterLoadPct: 92 },
    ];
    const sites = [
        { id: "A", name: "Alpha", capacityMw: 1000 },
        { id: "B", name: "Bravo", capacityMw: 2000 },
        { id: "C", name: "Charlie", capacityMw: 3000 },
    ];

    it("rolls units into per-site totals and health counts", () => {
        const [a, b, c] = summarizeSites(units, sites);
        expect(a).toMatchObject({ id: "A", unitCount: 2, totalKbd: 1000, alarms: 1, warnings: 0, healthy: 1 });
        expect(b).toMatchObject({ id: "B", unitCount: 1, totalKbd: 800, alarms: 0, warnings: 1, healthy: 0 });
        expect(c).toMatchObject({ id: "C", unitCount: 0, totalKbd: 0, alarms: 0, warnings: 0, healthy: 0 });
    });

    it("computes utilization against rated kbd and zero-safe empty sites", () => {
        const [a, , c] = summarizeSites(units, sites);
        // rated = 1000 kbd * 2 units = 2000 kbd; throughput 1000 kbd => 50%.
        expect(a.ratedKbd).toBe(2000);
        expect(a.utilization).toBeCloseTo(50, 5);
        expect(c.utilization).toBe(0);
    });

    it("averages signal readings per site", () => {
        const [a] = summarizeSites(units, sites);
        expect(a.avgUnitTempC).toBeCloseTo(395, 5);
        expect(a.avgUtilizationPct).toBeCloseTo(84, 5);
    });
});

describe("signalState", () => {
    it("bands unit temperature into healthy/warning/alarm", () => {
        expect(signalState("moduleTemp", 350)).toBe("healthy");
        expect(signalState("moduleTemp", 400)).toBe("warning");
        expect(signalState("moduleTemp", 440)).toBe("alarm");
    });

    it("bands utilization into healthy/warning/alarm", () => {
        expect(signalState("inverterLoad", 80)).toBe("healthy");
        expect(signalState("inverterLoad", 92)).toBe("warning");
        expect(signalState("inverterLoad", 99)).toBe("alarm");
    });

    it("treats throughput and feed rate as informational (always healthy)", () => {
        expect(signalState("power", 9999)).toBe("healthy");
        expect(signalState("irradiance", 9999)).toBe("healthy");
    });
});

describe("derivePlantStatus", () => {
    it("is healthy when unit temp and utilization are nominal", () => {
        expect(derivePlantStatus(350, 70)).toBe("healthy");
    });

    it("escalates to the worst band across health signals", () => {
        expect(derivePlantStatus(400, 70)).toBe("warning");
        expect(derivePlantStatus(440, 70)).toBe("alarm");
        expect(derivePlantStatus(350, 99)).toBe("alarm");
    });
});

describe("thresholdRows", () => {
    it("flattens every signal into an ontology-grounded threshold row", () => {
        const rows = thresholdRows();
        expect(rows.map((r) => r.signalKey)).toEqual(["power", "irradiance", "moduleTemp", "inverterLoad"]);
    });

    it("carries the ontology property, unit and bands for a health signal", () => {
        const temp = thresholdRows().find((r) => r.signalKey === "moduleTemp");
        expect(temp).toMatchObject({
            ontologyProperty: "UnitTempC",
            unit: "\u00b0C",
            warn: 380,
            alarm: 430,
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
        expect(signalState("moduleTemp", 300)).toBe("healthy");
        const applied = applyThresholdOverrides([
            { signalKey: "moduleTemp", ontologyProperty: "UnitTempC", unit: "\u00b0C", warn: 200, alarm: 250, governsHealth: true },
        ]);
        expect(applied).toBe(1);
        expect(signalState("moduleTemp", 300)).toBe("alarm");
        expect(signalState("moduleTemp", 220)).toBe("warning");
    });

    it("surfaces overridden bands through thresholdRows and derived status", () => {
        applyThresholdOverrides([
            { signalKey: "inverterLoad", ontologyProperty: "UtilizationPct", unit: "%", warn: 70, alarm: 80, governsHealth: true },
        ]);
        const load = thresholdRows().find((r) => r.signalKey === "inverterLoad");
        expect(load).toMatchObject({ warn: 70, alarm: 80 });
        expect(derivePlantStatus(300, 82)).toBe("alarm");
    });

    it("ignores malformed rows (unknown key, inverted or negative bands)", () => {
        const applied = applyThresholdOverrides([
            { signalKey: "bogus", ontologyProperty: "X", unit: "", warn: 1, alarm: 2, governsHealth: true },
            { signalKey: "moduleTemp", ontologyProperty: "UnitTempC", unit: "\u00b0C", warn: 450, alarm: 400, governsHealth: true },
            { signalKey: "inverterLoad", ontologyProperty: "UtilizationPct", unit: "%", warn: -1, alarm: 50, governsHealth: true },
        ]);
        expect(applied).toBe(0);
        expect(signalState("moduleTemp", 450)).toBe("alarm");
        expect(signalState("moduleTemp", 300)).toBe("healthy");
        expect(signalState("inverterLoad", 80)).toBe("healthy");
    });

    it("clearThresholdOverrides restores the compiled-in defaults", () => {
        applyThresholdOverrides([
            { signalKey: "moduleTemp", ontologyProperty: "UnitTempC", unit: "\u00b0C", warn: 200, alarm: 250, governsHealth: true },
        ]);
        expect(signalState("moduleTemp", 300)).toBe("alarm");
        clearThresholdOverrides();
        expect(signalState("moduleTemp", 300)).toBe("healthy");
        expect(thresholdRows().find((r) => r.signalKey === "moduleTemp")).toMatchObject({ warn: 380, alarm: 430 });
    });
});

describe("formatBand", () => {
    it("renders the warn and alarm limits for a banded signal", () => {
        expect(formatBand({ warn: 380, alarm: 430, unit: "\u00b0C" })).toBe("warn \u2265 380\u00b0C \u00b7 alarm \u2265 430\u00b0C");
    });

    it("labels an unbanded signal as informational", () => {
        expect(formatBand({ warn: Infinity, alarm: Infinity, unit: "kbd" })).toBe("informational");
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

describe("derivePriority", () => {
    it("returns P1 for severe anomaly or imminent alarm", () => {
        expect(derivePriority(0.8, null)).toBe("P1");
        expect(derivePriority(0.1, 2)).toBe("P1");
    });

    it("returns P2 for moderate severity or medium ETA", () => {
        expect(derivePriority(0.55, null)).toBe("P2");
        expect(derivePriority(0.1, 7)).toBe("P2");
    });

    it("returns P3 when neither severity nor imminence is elevated", () => {
        expect(derivePriority(0.2, null)).toBe("P3");
        expect(derivePriority(0.2, 20)).toBe("P3");
    });
});

describe("recommendComponent (refinery assets)", () => {
    it("suggests the Pump when utilization severity dominates", () => {
        expect(recommendComponent(300, 97)).toBe("Pump");
    });

    it("suggests the Heat Exchanger when unit-temperature severity dominates", () => {
        expect(recommendComponent(429, 60)).toBe("Heat Exchanger");
    });
});

describe("recommendComponentStable", () => {
    it("returns the raw recommendation when there is no previous value", () => {
        expect(recommendComponentStable(429, 60, null)).toBe("Heat Exchanger");
        expect(recommendComponentStable(300, 97, undefined)).toBe("Pump");
    });

    it("holds the previous component when the two severities are within the margin", () => {
        // Near-equal severities: hysteresis keeps the previously-shown component.
        expect(recommendComponentStable(385, 91, "Pump")).toBe("Pump");
        expect(recommendComponentStable(385, 91, "Heat Exchanger")).toBe("Heat Exchanger");
    });

    it("flips to the raw recommendation when the gap exceeds the margin", () => {
        expect(recommendComponentStable(500, 60, "Pump")).toBe("Heat Exchanger");
    });
});

describe("currentShiftByHour", () => {
    it("maps daytime hours to the day shift", () => {
        expect(currentShiftByHour(7)).toBe("day");
        expect(currentShiftByHour(14)).toBe("day");
    });

    it("maps late-afternoon hours to the swing shift", () => {
        expect(currentShiftByHour(15)).toBe("swing");
        expect(currentShiftByHour(22)).toBe("swing");
    });

    it("maps overnight hours to the night shift", () => {
        expect(currentShiftByHour(23)).toBe("night");
        expect(currentShiftByHour(3)).toBe("night");
    });
});
