//-----------------------------------------------------------------------
// <copyright company="Microsoft Corporation">
//        Copyright (c) Microsoft Corporation.  All rights reserved.
//        Licensed under the MIT license. See LICENSE file in the project root for full license information.
// </copyright>
//-----------------------------------------------------------------------

import { afterEach, describe, it, expect, vi } from "vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import App from "@/App";
import { getPowerBIReportUrls, PowerBIReport } from "@/components/powerbi-report";
import { WindFleetReport } from "@/components/wind-fleet-dashboard";

const localDemoModeMock = vi.hoisted(() => vi.fn(() => true));

vi.mock("@/lib/local-demo-mode", () => ({
    isLocalDemoMode: localDemoModeMock,
}));

afterEach(() => {
    localDemoModeMock.mockReset();
    localDemoModeMock.mockReturnValue(true);
    vi.unstubAllEnvs();
    vi.unstubAllGlobals();
    window.history.replaceState(null, "", "/");
});

describe("App", () => {
    it("renders without throwing", () => {
        expect(() => render(<App />)).not.toThrow();
    });

    it("mounts content into the document", () => {
        render(<App />);
        expect(document.body).not.toBeEmptyDOMElement();
    });

    it("opens on Vision Vent and navigates to the report", () => {
        window.history.replaceState(null, "", "/");
        try {
            render(<App />);
            expect(screen.getByRole("heading", { name: "Vision Vent" })).toBeVisible();
            fireEvent.click(screen.getByRole("button", { name: "Open fleet report" }));
            expect(screen.getByRole("heading", { name: "Wind fleet report" })).toBeVisible();
            expect(window.location.hash).toMatch(/^#\/report/);
        } finally {
            window.history.replaceState(null, "", "/");
        }
    });

    it("shows the Power BI integration entry without leaving local demo mode", () => {
        render(<App />);
        fireEvent.click(screen.getAllByRole("button", { name: "Power BI" })[0]);
        expect(screen.getByRole("heading", { name: "Live report paused in local demo mode" })).toBeVisible();
    });

    it("opens the Power BI report directly from Vision Vent", () => {
        render(<App />);
        fireEvent.click(screen.getByRole("button", { name: "Open Power BI report" }));
        expect(window.location.hash).toMatch(/^#\/powerbi/);
        expect(screen.getByRole("heading", { name: "Live report paused in local demo mode" })).toBeVisible();
    });
});

describe("Power BI report embed", () => {
    it("embeds the configured report and offers a direct Power BI link when live mode is enabled", () => {
        localDemoModeMock.mockReturnValue(false);
        vi.stubEnv("VITE_POWERBI_REPORT_ID", "11111111-1111-4111-8111-111111111111");
        vi.stubEnv("VITE_POWERBI_WORKSPACE_ID", "22222222-2222-4222-8222-222222222222");
        vi.stubEnv("VITE_POWERBI_EMBED_HOST", "https://app.powerbi.com");
        vi.stubEnv("VITE_POWERBI_EMBED_CONFIG", "sample-config");
        render(<PowerBIReport />);
        const frame = screen.getByTitle("WindTurbine Demo Power BI report");
        const embedUrl = new URL(frame.getAttribute("src")!);
        expect(embedUrl.origin).toBe("https://app.powerbi.com");
        expect(embedUrl.searchParams.get("reportId")).toBe("11111111-1111-4111-8111-111111111111");
        expect(embedUrl.searchParams.get("groupId")).toBe("22222222-2222-4222-8222-222222222222");
        expect(embedUrl.searchParams.get("autoAuth")).toBe("true");
        expect(embedUrl.searchParams.get("config")).toBe("sample-config");
        expect(screen.getByRole("link", { name: "Open in Power BI ↗" })).toHaveAttribute(
            "href",
            "https://app.powerbi.com/groups/22222222-2222-4222-8222-222222222222/reports/11111111-1111-4111-8111-111111111111",
        );
    });

    it("shows a clear message when the report is not configured", () => {
        localDemoModeMock.mockReturnValue(false);
        vi.stubEnv("VITE_POWERBI_REPORT_ID", "");
        vi.stubEnv("VITE_POWERBI_WORKSPACE_ID", "");
        render(<PowerBIReport />);
        expect(screen.getByRole("status")).toHaveTextContent("Power BI report not configured");
        expect(screen.queryByTitle("WindTurbine Demo Power BI report")).not.toBeInTheDocument();
    });

    it("rejects non-Power BI embed hosts", () => {
        vi.stubEnv("VITE_POWERBI_REPORT_ID", "report");
        vi.stubEnv("VITE_POWERBI_WORKSPACE_ID", "workspace");
        vi.stubEnv("VITE_POWERBI_EMBED_HOST", "https://example.com");
        expect(() => getPowerBIReportUrls()).toThrow("approved Microsoft Power BI HTTPS host");
    });
});

describe("Wind assistant conversation", () => {
    it("offers a separate Fabric Data Agent link only outside local demo mode", () => {
        window.history.replaceState(null, "", "/#/ask");
        vi.stubEnv("VITE_DATA_AGENT_WEB_URL", "https://msit.powerbi.com/groups/workspace/aiskills/agent");
        const { rerender } = render(<App />);
        expect(screen.queryByRole("link", { name: /Open Wind Data Agent in Fabric/ })).not.toBeInTheDocument();
        localDemoModeMock.mockReturnValue(false);
        rerender(<App />);
        const agentLink = screen.getByRole("link", { name: /Open Wind Data Agent in Fabric/ });
        expect(agentLink).toHaveAttribute("href", "https://msit.powerbi.com/groups/workspace/aiskills/agent");
        expect(agentLink).toHaveAttribute("target", "_blank");
        expect(agentLink).toHaveAttribute("rel", "noopener noreferrer");
        expect(screen.getByText(/Opens a separate Fabric chat/)).toBeVisible();
        vi.stubEnv("VITE_DATA_AGENT_WEB_URL", "");
        rerender(<App />);
        expect(screen.queryByRole("link", { name: /Open Wind Data Agent in Fabric/ })).not.toBeInTheDocument();
    });

    it("reports an invalid Data Agent portal link instead of rendering it", () => {
        window.history.replaceState(null, "", "/#/ask");
        localDemoModeMock.mockReturnValue(false);
        vi.stubEnv("VITE_DATA_AGENT_WEB_URL", "https://example.com/agent");
        render(<App />);
        expect(screen.queryByRole("link", { name: /Open Wind Data Agent in Fabric/ })).not.toBeInTheDocument();
        expect(screen.getByRole("alert")).toHaveTextContent("Data Agent link must use an approved Fabric or Power BI HTTPS host.");
    });

    it("shows that Work IQ is disabled in local demo mode without sending a request", async () => {
        window.history.replaceState(null, "", "/#/ask");
        vi.stubEnv("VITE_WORK_IQ_URL", "/api/work-iq/wind");
        const fetchMock = vi.fn();
        vi.stubGlobal("fetch", fetchMock);
        render(<App />);
        fireEvent.change(screen.getByLabelText("Answer source"), { target: { value: "work-iq" } });
        expect(screen.getByText(/Remote sources are disabled in local demo mode/)).toBeVisible();
        fireEvent.change(screen.getByLabelText("Fleet question"), { target: { value: "Summarize my meetings" } });
        fireEvent.click(screen.getByRole("button", { name: "Ask Work IQ" }));
        expect(await screen.findByRole("alert")).toHaveTextContent("Work IQ is unavailable in local demo mode.");
        expect(fetchMock).not.toHaveBeenCalled();
    });

    it("answers fleet-wide questions from all turbines, not only the first 24", async () => {
        window.history.replaceState(null, "", "/#/ask");
        render(<App />);
        fireEvent.click(screen.getByRole("button", { name: "How many turbines total?" }));
        const conversation = await screen.findByRole("log", { name: "Conversation" });
        expect(within(conversation).getByText(/31 turbines across 6 site\(s\)/)).toBeVisible();
        expect(within(conversation).getByText("synthetic telemetry rows: 31")).toBeVisible();
        expect(within(conversation).queryByText(/% sure/)).not.toBeInTheDocument();
    });

    it("keeps answers visible while sending each question independently and resets the chat", async () => {
        window.history.replaceState(null, "", "/#/ask");
        render(<App />);
        const input = screen.getByLabelText("Fleet question");
        expect(screen.getByText("Fleet snapshot: simulated telemetry.")).toBeVisible();
        const firstQuestion = "Which site has the highest output now?";
        const secondQuestion = "Any turbines in alarm?";
        fireEvent.change(input, { target: { value: firstQuestion } });
        fireEvent.keyDown(input, { key: "Enter" });
        let conversation = await screen.findByRole("log", { name: "Conversation" });
        expect(within(conversation).getByText(firstQuestion)).toBeVisible();
        expect(within(conversation).getByText("no Fabric or Data Agent request sent")).toBeVisible();
        fireEvent.change(input, { target: { value: secondQuestion } });
        fireEvent.keyDown(input, { key: "Enter" });
        conversation = await screen.findByRole("log", { name: "Conversation" });
        expect(within(conversation).getByText(firstQuestion)).toBeVisible();
        expect(within(conversation).getByText(secondQuestion)).toBeVisible();
        fireEvent.click(screen.getByRole("button", { name: /New chat/ }));
        expect(screen.queryByRole("log", { name: "Conversation" })).not.toBeInTheDocument();
        expect(input).toHaveValue("");
    });
});

describe("Wind fleet report", () => {
    it("cross-filters the KPI cards and table, handles empty selections and drills into a turbine", () => {
        const inspect = vi.fn();
        render(<WindFleetReport fromFabric={false} onInspect={inspect} readings={[
            { id: "WT-A", siteId: "a", siteName: "Ridge", windMs: 8, powerKw: 1000, status: "healthy" },
            { id: "WT-B", siteId: "b", siteName: "Coast", windMs: 12, powerKw: 3000, status: "alarm" },
        ]} />);
        expect(screen.getByText("Simulated telemetry")).toBeVisible();
        expect(screen.getByText("Power output").nextElementSibling).toHaveTextContent("4 MW");
        fireEvent.click(screen.getByRole("button", { name: "Coast, 3 MW" }));
        const table = screen.getByRole("table");
        expect(within(table).queryByText("WT-A")).not.toBeInTheDocument();
        expect(screen.getByText("Turbines in scope").nextElementSibling).toHaveTextContent("1");
        expect(screen.getByText("Average wind speed").nextElementSibling).toHaveTextContent("12 m/s");
        fireEvent.click(within(table).getByRole("button", { name: "WT-B" }));
        expect(inspect).toHaveBeenCalledWith("WT-B");
        fireEvent.change(screen.getByLabelText("Turbine status"), { target: { value: "healthy" } });
        expect(screen.getByRole("status")).toHaveTextContent("No turbines match");
        fireEvent.click(screen.getByRole("button", { name: "Clear filters" }));
        expect(within(screen.getByRole("table")).getByText("WT-A")).toBeVisible();
    });
});
