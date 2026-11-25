/// <reference types="vite/client" />

interface ImportMetaEnv {
  /** Rayfin API base URL (e.g. http://localhost:5168). */
  readonly VITE_RAYFIN_API_URL?: string;
  /** Rayfin publishable key (pk-...). */
  readonly VITE_RAYFIN_PUBLISHABLE_KEY?: string;
  /** Fabric workspace ID — maps to FabricAuthOptions.workspaceId. */
  readonly VITE_FABRIC_WORKSPACE_ID?: string;
  /** Fabric/Rayfin item ID — maps to FabricAuthOptions.projectId. */
  readonly VITE_FABRIC_ITEM_ID?: string;
  /** Fabric portal base URL (e.g. https://app.fabric.microsoft.com/). */
  readonly VITE_FABRIC_PORTAL_URL?: string;
  /** Semantic-model connection alias for live turbine telemetry (see fabric.yaml). When unset, the app uses its built-in synthetic feed. */
  readonly VITE_LIVE_TELEMETRY_MODEL?: string;
  /** Authenticated application gateway for Power BI questions. */
  readonly VITE_FABRIC_IQ_URL?: string;
  /** Authenticated application gateway for Microsoft 365 Work IQ questions. */
  readonly VITE_WORK_IQ_URL?: string;
  /** Optional link to a Data Agent in the Fabric portal; not an API endpoint. */
  readonly VITE_DATA_AGENT_WEB_URL?: string;
  /** Power BI report and workspace IDs for the secure embedded report view. */
  readonly VITE_POWERBI_REPORT_ID?: string;
  readonly VITE_POWERBI_WORKSPACE_ID?: string;
  /** Power BI service host (msit.powerbi.com or app.powerbi.com). */
  readonly VITE_POWERBI_EMBED_HOST?: string;
  /** Optional Power BI embed configuration supplied by the report URL. */
  readonly VITE_POWERBI_EMBED_CONFIG?: string;
  /** Explicit local-only preview; honored in Vite development mode only. */
  readonly VITE_LOCAL_DEMO_MODE?: string;
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}