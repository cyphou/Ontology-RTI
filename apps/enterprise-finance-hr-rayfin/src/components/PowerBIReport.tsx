import { ExternalLink } from 'lucide-react';

const guidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function getPowerBIReportUrls(workspaceId?: string, reportId?: string) {
  const workspace = workspaceId?.trim() ?? '';
  const report = reportId?.trim() ?? '';
  if (!guidPattern.test(workspace) || !guidPattern.test(report)) return null;

  const embed = new URL('https://app.powerbi.com/reportEmbed');
  embed.searchParams.set('reportId', report);
  embed.searchParams.set('groupId', workspace);
  embed.searchParams.set('autoAuth', 'true');
  return {
    embedUrl: embed.toString(),
    reportUrl: `https://app.fabric.microsoft.com/groups/${workspace}/reports/${report}`,
  };
}

export function PowerBIReport() {
  const urls = getPowerBIReportUrls(import.meta.env.VITE_POWERBI_WORKSPACE_ID, import.meta.env.VITE_POWERBI_REPORT_ID);
  return <div className="powerbi-report">
    <div className="powerbi-heading">
      <div><p className="eyebrow">POWER BI / FABRIC</p><h2>Enterprise Finance + HR report</h2><p>Explore the published finance, workforce and talent pages.</p></div>
      {urls && <a className="powerbi-link" href={urls.reportUrl} target="_blank" rel="noopener noreferrer">Open in Power BI <ExternalLink size={16} aria-hidden="true" /></a>}
    </div>
    {urls ? <>
      <iframe className="powerbi-frame" title="Enterprise Finance and HR Power BI report" src={urls.embedUrl} allowFullScreen referrerPolicy="strict-origin-when-cross-origin" />
      <p className="powerbi-hint">Power BI sign-in and report permissions are required. If the embedded report does not load, allow sign-in popups or open it in Power BI. Select one fiscal period for a point-in-time headcount and FTE snapshot.</p>
    </> : <div className="powerbi-empty" role="status"><h3>Power BI report not configured</h3><p>Configure the workspace and report IDs before building the app.</p></div>}
  </div>;
}