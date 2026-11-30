/// <reference types="vite/client" />

interface ImportMetaEnv {
  readonly VITE_LIVE_TELEMETRY_MODEL?: string;
  readonly VITE_RAYFIN_LIVE_TELEMETRY_MODEL?: string;
  readonly VITE_FABRIC_IQ_URL?: string;
  readonly VITE_DATA_AGENT_URL?: string;
  readonly VITE_DATA_AGENT_ID?: string;
  readonly VITE_DATA_AGENT_MODE?: string;
  readonly VITE_DATA_AGENT_MCP_TOOL?: string;
  readonly VITE_RAYFIN_API_URL?: string;
  readonly VITE_RAYFIN_PUBLISHABLE_KEY?: string;
  readonly VITE_FABRIC_WORKSPACE_ID?: string;
  readonly VITE_FABRIC_ITEM_ID?: string;
  readonly VITE_FABRIC_PORTAL_URL?: string;
  readonly VITE_POWERBI_WORKSPACE_ID?: string;
  readonly VITE_POWERBI_REPORT_ID?: string;
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}
