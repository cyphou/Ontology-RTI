//-----------------------------------------------------------------------
// <copyright company="Microsoft Corporation">
//        Copyright (c) Microsoft Corporation.  All rights reserved.
//        Licensed under the MIT license. See LICENSE file in the project root for full license information.
// </copyright>
//-----------------------------------------------------------------------

import { describe, it, expect, vi } from "vitest";

// Keep the module offline: the pure helpers under test never touch the client,
// but importing the service pulls in the Fabric client barrel.
vi.mock("@/lib/fabric-client", () => ({
    getFabricClient: () => ({ semanticModel: () => ({ query: vi.fn() }) }),
}));

import {
    tableToRecords,
    recordsToPlants,
    recordsToArrays,
    recordsToReadings,
    pivotReadings,
    escapeDaxString,
    daxPowerHistory,
    daxAnomalyScores,
    recordsToHistory,
    recordsToAnomalyScores,
    fetchPowerHistory,
    fetchAnomalyScores,
    DEFAULT_HISTORY_LIMIT,
    DEFAULT_ANOMALY_LIMIT,
} from "@/services/live-telemetry.service";

describe("live-telemetry.service", () => {
    it("is not configured when VITE_LIVE_TELEMETRY_MODEL is unset", async () => {
        vi.resetModules();
        vi.stubEnv("VITE_LIVE_TELEMETRY_MODEL", undefined);
        try {
            const service = await import("@/services/live-telemetry.service");
            expect(service.isLiveTelemetryConfigured()).toBe(false);
        } finally {
            vi.unstubAllEnvs();
        }
    });

    it("is configured when a live semantic-model alias is provided", async () => {
        vi.resetModules();
        vi.stubEnv("VITE_LIVE_TELEMETRY_MODEL", "solarFarmModel");
        try {
            const service = await import("@/services/live-telemetry.service");
            expect(service.isLiveTelemetryConfigured()).toBe(true);
        } finally {
            vi.unstubAllEnvs();
        }
    });

    it("maps SDK query tables to records regardless of column order", () => {
        const table = {
            columns: [{ name: "sensortelemetry[Value]" }, { name: "ArrayId" }],
            rows: [[212.5, "CESTAS-PV-01"]],
        };

        const records = tableToRecords(table as never);

        expect(records).toEqual([{ value: 212.5, arrayid: "CESTAS-PV-01" }]);
    });

    it("projects plant records and drops rows without an id", () => {
        const plants = recordsToPlants([
            { plantid: "CESTAS", plantname: "Cestas", latitude: 44.74, longitude: -0.68, capacitymwc: 300 },
            { plantid: "", plantname: "orphan" },
        ]);

        expect(plants).toEqual([
            { plantId: "CESTAS", plantName: "Cestas", latitude: 44.74, longitude: -0.68, capacityMwc: 300 },
        ]);
    });

    it("projects array → plant records", () => {
        const arrays = recordsToArrays([
            { arrayid: "CESTAS-PV-01", plantid: "CESTAS" },
            { arrayid: "", plantid: "CESTAS" },
        ]);

        expect(arrays).toEqual([{ arrayId: "CESTAS-PV-01", plantId: "CESTAS" }]);
    });

    it("pivots latest readings by sensor type into app signals", () => {
        const readings = recordsToReadings([
            { arrayid: "CESTAS-PV-01", sensortype: "AcPower", value: 210 },
            { arrayid: "CESTAS-PV-01", sensortype: "Irradiance", value: 640 },
            { arrayid: "CESTAS-PV-01", sensortype: "ModuleTemp", value: 48 },
            { arrayid: "CESTAS-PV-01", sensortype: "InverterLoad", value: 72 },
            { arrayid: "CESTAS-PV-01", sensortype: "UnknownDevice", value: 999 },
        ]);

        const metrics = pivotReadings(readings);

        expect(metrics).toHaveLength(1);
        expect(metrics[0]).toEqual({
            arrayId: "CESTAS-PV-01",
            powerKw: 210,
            irradianceWm2: 640,
            moduleTempC: 48,
            inverterLoadPct: 72,
        });
    });

    it("keeps arrays independent when pivoting", () => {
        const metrics = pivotReadings([
            { arrayId: "CESTAS-PV-01", sensorType: "AcPower", value: 100 },
            { arrayId: "CESTAS-PV-02", sensorType: "AcPower", value: 200 },
        ]);

        expect(metrics).toHaveLength(2);
        expect(metrics.find((m) => m.arrayId === "CESTAS-PV-01")?.powerKw).toBe(100);
        expect(metrics.find((m) => m.arrayId === "CESTAS-PV-02")?.powerKw).toBe(200);
    });
});

describe("timeseries history", () => {
    it("escapes double quotes for DAX string literals", () => {
        expect(escapeDaxString('CESTAS-"PV"-01')).toBe('CESTAS-""PV""-01');
    });

    it("builds a TOPN AcPower-filtered query ordered oldest-to-newest", () => {
        const dax = daxPowerHistory("CESTAS-PV-01", 5);
        expect(dax).toContain("EVALUATE TOPN(5,");
        expect(dax).toContain('[ArrayId] = "CESTAS-PV-01"');
        expect(dax).toContain('[SensorType] = "AcPower"');
        expect(dax).toContain("ORDER BY [Timestamp] ASC");
    });

    it("defaults the limit and escapes the array id inside the query", () => {
        const dax = daxPowerHistory('A"B');
        expect(dax).toContain(`EVALUATE TOPN(${DEFAULT_HISTORY_LIMIT},`);
        expect(dax).toContain('[ArrayId] = "A""B"');
    });

    it("orders history oldest-to-newest and rounds AC-power values", () => {
        const history = recordsToHistory([
            { timestamp: "2024-01-01T00:02:00Z", value: 800.04 },
            { timestamp: "2024-01-01T00:00:00Z", value: 500.06 },
            { timestamp: "2024-01-01T00:01:00Z", value: 690.02 },
        ]);
        expect(history).toEqual([500.1, 690, 800]);
    });

    it("drops rows without a timestamp", () => {
        const history = recordsToHistory([
            { timestamp: "", value: 500 },
            { timestamp: "2024-01-01T00:00:00Z", value: 690 },
        ]);
        expect(history).toEqual([690]);
    });

    it("returns null when not configured", async () => {
        expect(await fetchPowerHistory("CESTAS-PV-01")).toBeNull();
    });

    it("returns null for an empty array id", async () => {
        expect(await fetchPowerHistory("")).toBeNull();
    });

    it("builds a bounded anomaly query with module temp and inverter load signals", () => {
        const dax = daxAnomalyScores("CESTAS-PV-01", 8);
        expect(dax).toContain("TOPN(8,");
        expect(dax).toContain('sensortelemetry[ArrayId] = "CESTAS-PV-01"');
        expect(dax).toContain('sensortelemetry[SensorType] = "ModuleTemp"');
        expect(dax).toContain('sensortelemetry[SensorType] = "InverterLoad"');
        expect(dax).toContain("ORDER BY [Timestamp] ASC");
    });

    it("defaults anomaly query limit and escapes the array id", () => {
        const dax = daxAnomalyScores('A"B');
        expect(dax).toContain(`TOPN(${DEFAULT_ANOMALY_LIMIT},`);
        expect(dax).toContain('sensortelemetry[ArrayId] = "A""B"');
    });

    it("maps anomaly signal records into clamped solar anomaly scores", () => {
        const scores = recordsToAnomalyScores([
            { timestamp: "2024-01-01T00:01:00Z", moduletemp: 70, inverterload: 89 },
            { timestamp: "2024-01-01T00:00:00Z", moduletemp: 60, inverterload: 80 },
            { timestamp: "2024-01-01T00:02:00Z", moduletemp: 120, inverterload: 120 },
            { timestamp: "", moduletemp: 70, inverterload: 89 },
        ]);

        expect(scores).toEqual([0, 0.5, 1]);
    });

    it("returns null anomaly history when live telemetry is not configured", async () => {
        expect(await fetchAnomalyScores("CESTAS-PV-01")).toBeNull();
    });

    it("returns null anomaly history for an empty array id", async () => {
        expect(await fetchAnomalyScores("")).toBeNull();
    });
});
