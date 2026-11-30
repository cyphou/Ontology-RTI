import type { PlanningMetrics } from "./planning-metrics.service";
import { queryFabricIq } from "../../../shared/fabric-iq";

export const aggregateQuestions = [
    "How does total actual spend compare with the approved budget?",
    "What is the planned workforce capacity in aggregate FTE?",
    "What is the enterprise-wide absence rate?",
    "How many open roles are in the aggregate recruitment pipeline?",
] as const;

export interface PlanningAnswer {
    text: string;
    source: "power-bi-fabric-iq" | "agent" | "fallback" | "not-run";
    evidence?: string[];
    fallbackReason?: string;
}

export function isFabricIqConfigured(url = import.meta.env.VITE_FABRIC_IQ_URL): boolean {
    return Boolean(url?.trim());
}

export async function askPlanningQuestion(
    question: string,
    metrics: PlanningMetrics,
    iqUrl = import.meta.env.VITE_FABRIC_IQ_URL,
): Promise<PlanningAnswer> {
    const prompt = question.trim();
    if (!iqUrl?.trim()) return askDataAgent(prompt, metrics);

    // The new route (including its legacy fallback) accepts only approved aggregate prompts.
    if (!aggregateQuestions.some((approved) => approved === prompt)) {
        return { source: "not-run", text: "Choose an approved aggregate planning question. Individual HR requests are not supported." };
    }

    try {
        const { answer, evidence } = await queryFabricIq(iqUrl, prompt);
        return { text: answer, evidence, source: "power-bi-fabric-iq" };
    } catch {
        const result = await askDataAgent(prompt, metrics);
        return { ...result, fallbackReason: "Power BI Fabric IQ gateway failed" };
    }
}

export function isDataAgentConfigured(url = import.meta.env.VITE_DATA_AGENT_URL): boolean {
    return Boolean(url?.trim());
}

export function dataAgentPortalUrl(workspaceId = import.meta.env.VITE_POWERBI_WORKSPACE_ID, agentId = import.meta.env.VITE_DATA_AGENT_ID): string | undefined {
    const workspace = workspaceId?.trim() ?? "";
    const agent = agentId?.trim() ?? "";
    const guid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
    if (!guid.test(workspace) || !guid.test(agent)) return undefined;
    return `https://app.fabric.microsoft.com/groups/${workspace}/aiskills/${agent}`;
}

export function localPlanningAnswer(question: string, metrics: PlanningMetrics): PlanningAnswer {
    if (question === aggregateQuestions[1]) {
        return {
            source: "fallback",
            text: `Local planning answer: aggregate capacity is ${metrics.fte.toLocaleString("en-US")} FTE.`,
        };
    }
    if (question === aggregateQuestions[2] || question === aggregateQuestions[3]) {
        return {
            source: "fallback",
            text: "This question requires an available aggregate data source; no local answer is available.",
        };
    }
    const varianceDirection = metrics.variance > 0 ? "above" : "below";
    return {
        source: "fallback",
        text: `Local planning answer: actual spend is ${Math.abs(metrics.variance).toLocaleString("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 0 })} ${varianceDirection} budget. Review aggregate capacity assumptions before changing the forecast.`,
    };
}

export async function askDataAgent(question: string, metrics: PlanningMetrics, url = import.meta.env.VITE_DATA_AGENT_URL): Promise<PlanningAnswer> {
    if (!url?.trim()) return localPlanningAnswer(question, metrics);
    try {
        const response = await fetch(url, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            credentials: "include",
            body: JSON.stringify({ question, context: { metrics, privacy: "aggregate workforce only; no automated HR decisions" } }),
        });
        if (!response.ok) throw new Error(`Data Agent responded ${response.status}`);
        const payload = await response.json() as { answer?: unknown; summary?: unknown; text?: unknown };
        const text = [payload.answer, payload.summary, payload.text].find((value): value is string => typeof value === "string" && Boolean(value.trim()));
        if (!text) throw new Error("Data Agent returned no answer.");
        return { source: "agent", text: text.trim() };
    } catch {
        return localPlanningAnswer(question, metrics);
    }
}