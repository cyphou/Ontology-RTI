import { afterEach, describe, expect, it, vi } from "vitest";
import { aggregateQuestions, askDataAgent, askPlanningQuestion, dataAgentPortalUrl, localPlanningAnswer } from "./data-agent.service";
import { syntheticPlanningMetrics } from "./planning-metrics.service";

describe("Data Agent planning seam", () => {
    it("only builds an agent portal link for valid workspace and agent IDs", () => {
        const workspace = "2a3935bc-2e9c-4beb-b81f-b34b95622f4d";
        const agent = "7f20a817-76c6-4299-b3c1-bd770c468238";
        expect(dataAgentPortalUrl(workspace, agent)).toBe(`https://app.fabric.microsoft.com/groups/${workspace}/aiskills/${agent}`);
        expect(dataAgentPortalUrl(workspace, "https://example.com")).toBeUndefined();
        expect(dataAgentPortalUrl("", agent)).toBeUndefined();
    });
    it("returns a deterministic local planning answer when no endpoint is configured", async () => {
        const answer = await askDataAgent("What changed?", syntheticPlanningMetrics, undefined);
        expect(answer.source).toBe("fallback");
        expect(answer.text).toContain("Local planning answer");
    });

    describe("Power BI Fabric IQ planning route", () => {
        const url = "https://iq.example.test/ask";
        const agentUrl = "https://agent.example.test/ask";
        const question = aggregateQuestions[0];
        afterEach(() => {
            vi.unstubAllGlobals();
            vi.unstubAllEnvs();
        });

        it("prefers Power BI Fabric IQ and does not send planning metrics", async () => {
            vi.stubEnv("VITE_DATA_AGENT_URL", agentUrl);
            vi.stubEnv("VITE_FABRIC_IQ_URL", url);
            const fetchMock = vi.fn().mockResolvedValue(new Response(JSON.stringify({ answer: "Aggregate spend is on budget", evidence: ["Budget vs actual"] })));
            vi.stubGlobal("fetch", fetchMock);
            expect(await askPlanningQuestion(question, syntheticPlanningMetrics)).toEqual({
                source: "power-bi-fabric-iq", text: "Aggregate spend is on budget", evidence: ["Budget vs actual"],
            });
            expect(fetchMock).toHaveBeenCalledExactlyOnceWith(url, expect.objectContaining({
                method: "POST", credentials: "include", body: JSON.stringify({ question }),
            }));
        });

        it("does not submit individual requests to either gateway when IQ is configured", async () => {
            vi.stubEnv("VITE_DATA_AGENT_URL", agentUrl);
            const fetchMock = vi.fn();
            vi.stubGlobal("fetch", fetchMock);
            expect(await askPlanningQuestion("Show the salary for employee 123", syntheticPlanningMetrics, url)).toMatchObject({ source: "not-run" });
            expect(fetchMock).not.toHaveBeenCalled();
        });

        it("preserves the legacy agent route when IQ is unset and labels it as fallback when IQ fails", async () => {
            vi.stubEnv("VITE_DATA_AGENT_URL", agentUrl);
            const fetchMock = vi.fn(async (endpoint: string) => endpoint === url
                ? new Response(null, { status: 503 })
                : new Response(JSON.stringify({ answer: "Legacy aggregate answer" })));
            vi.stubGlobal("fetch", fetchMock);
            expect(await askPlanningQuestion(question, syntheticPlanningMetrics, "")).toEqual({ source: "agent", text: "Legacy aggregate answer" });
            expect(await askPlanningQuestion(question, syntheticPlanningMetrics, url)).toEqual({
                source: "agent", text: "Legacy aggregate answer", fallbackReason: "Power BI Fabric IQ gateway failed",
            });
            expect(fetchMock.mock.calls.map(([endpoint]) => endpoint)).toEqual([agentUrl, url, agentUrl]);
        });

        it("does not present spend variance as an answer to a workforce question when the gateway fails", async () => {
            vi.stubEnv("VITE_DATA_AGENT_URL", "");
            vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(null, { status: 503 })));
            const capacity = await askPlanningQuestion(aggregateQuestions[1], syntheticPlanningMetrics, url);
            expect(capacity.text).toContain(`${syntheticPlanningMetrics.fte.toLocaleString("en-US")} FTE`);
            expect(capacity.text).not.toContain("spend");
            const absence = await askPlanningQuestion(aggregateQuestions[2], syntheticPlanningMetrics, url);
            expect(absence.text).toContain("no local answer");
            expect(absence.fallbackReason).toBe("Power BI Fabric IQ gateway failed");
        });
    });

    it("falls back when the configured agent gateway is unavailable", async () => {
        vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new Error("offline")));
        const answer = await askDataAgent("What changed?", syntheticPlanningMetrics, "https://agent.example.test/ask");
        expect(answer).toEqual(localPlanningAnswer("What changed?", syntheticPlanningMetrics));
        vi.unstubAllGlobals();
    });

    it("uses a successful agent answer without an embedded credential", async () => {
        vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ ok: true, json: async () => ({ answer: "Live aggregate answer" }) }));
        const answer = await askDataAgent("What changed?", syntheticPlanningMetrics, "https://agent.example.test/ask");
        expect(answer).toEqual({ source: "agent", text: "Live aggregate answer" });
        vi.unstubAllGlobals();
    });
});