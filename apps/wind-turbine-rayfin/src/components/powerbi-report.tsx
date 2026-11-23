import { isLocalDemoMode } from "@/lib/local-demo-mode";

const DEFAULT_EMBED_HOST = "https://app.powerbi.com";
const ALLOWED_EMBED_HOSTS = new Set(["msit.powerbi.com", "app.powerbi.com"]);

export function getPowerBIReportUrls() {
    const reportId = import.meta.env.VITE_POWERBI_REPORT_ID?.trim();
    const workspaceId = import.meta.env.VITE_POWERBI_WORKSPACE_ID?.trim();
    const host = import.meta.env.VITE_POWERBI_EMBED_HOST?.trim() || DEFAULT_EMBED_HOST;
    if (!reportId || !workspaceId) {
        return null;
    }
    const parsedHost = new URL(host);

    if (parsedHost.protocol !== "https:" || !ALLOWED_EMBED_HOSTS.has(parsedHost.hostname)) {
        throw new Error("Power BI report host must be an approved Microsoft Power BI HTTPS host.");
    }

    const embedUrl = new URL("/reportEmbed", parsedHost.origin);
    embedUrl.searchParams.set("reportId", reportId);
    embedUrl.searchParams.set("groupId", workspaceId);
    embedUrl.searchParams.set("w", "2");
    const embedConfig = import.meta.env.VITE_POWERBI_EMBED_CONFIG?.trim();
    if (embedConfig) {
        embedUrl.searchParams.set("config", embedConfig);
    }
    embedUrl.searchParams.set("autoAuth", "true");

    const reportUrl = new URL(
        `/groups/${encodeURIComponent(workspaceId)}/reports/${encodeURIComponent(reportId)}`,
        parsedHost.origin,
    );

    return { embedUrl: embedUrl.toString(), reportUrl: reportUrl.toString() };
}

export function PowerBIReport() {
    if (isLocalDemoMode()) {
        return (
            <section className="flex h-full min-h-[420px] items-center justify-center p-6">
                <div className="max-w-xl rounded-2xl border border-border bg-card p-6 text-center shadow-sm">
                    <p className="text-xs font-semibold uppercase tracking-[0.2em] text-wind-warning">Power BI · Fabric integration</p>
                    <h2 className="mt-2 text-xl font-semibold text-foreground">Live report paused in local demo mode</h2>
                    <p className="mt-3 text-sm leading-6 text-muted-foreground">
                        The local preview stays offline. Open the app in its Fabric workspace to sign in and view the
                        WindTurbine Demo report with your Power BI permissions.
                    </p>
                </div>
            </section>
        );
    }

    const urls = getPowerBIReportUrls();
    if (!urls) {
        return (
            <section className="flex h-full min-h-[420px] items-center justify-center p-6">
                <div role="status" className="max-w-xl rounded-2xl border border-border bg-card p-6 text-center shadow-sm">
                    <h2 className="text-xl font-semibold text-foreground">Power BI report not configured</h2>
                    <p className="mt-3 text-sm leading-6 text-muted-foreground">
                        Configure the report and workspace IDs to enable the embedded report.
                    </p>
                </div>
            </section>
        );
    }
    const { embedUrl, reportUrl } = urls;

    return (
        <section className="flex h-full min-h-[520px] min-w-0 flex-col gap-3 p-3 md:p-5" aria-label="Embedded Power BI report">
            <header className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-border bg-card px-4 py-3">
                <div>
                    <p className="text-[10px] font-semibold uppercase tracking-[0.18em] text-primary">Power BI · Fabric</p>
                    <h2 className="mt-1 text-base font-semibold text-foreground">WindTurbine Demo</h2>
                    <p className="mt-1 text-xs text-muted-foreground">Secure embed · report permissions and row-level security are preserved.</p>
                </div>
                <a
                    href={reportUrl}
                    target="_blank"
                    rel="noreferrer"
                    className="rounded-lg border border-input bg-card px-3 py-2 text-xs font-semibold text-primary transition hover:bg-accent"
                >
                    Open in Power BI ↗
                </a>
            </header>
            <div className="min-h-0 flex-1 overflow-hidden rounded-xl border border-border bg-card">
                <iframe
                    title="WindTurbine Demo Power BI report"
                    src={embedUrl}
                    className="h-full min-h-[520px] w-full border-0"
                    allowFullScreen
                    referrerPolicy="strict-origin-when-cross-origin"
                />
            </div>
            <p className="px-1 text-[11px] leading-5 text-muted-foreground">
                Sign-in and report access are managed by Power BI. If the report does not load in the embedded view,
                use “Open in Power BI” to authenticate or request access.
            </p>
        </section>
    );
}
