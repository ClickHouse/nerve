import { create } from 'zustand';
import { api } from '../api/client';
import { isHosted } from '../api/hosted';
import type { McpAppsConfig } from '../types/mcpApps';

/**
 * Whether this Nerve hosts MCP Apps: the widgets of an answer, and the
 * interactive views that MCP servers give for their tools. `GET
 * /api/mcp-apps/config` says so. The feature is off by default, and off
 * until the answer is here, so a Nerve without it shows every tool call as
 * an ordinary card and asks nothing more than this one read.
 */
interface McpAppsState {
  /** The feature is on: the gateway serves the sandbox page at this address, and widgets are drawn. */
  enabled: boolean;
  /** The views of MCP servers are shown too: the feature is on, and not behind the sign-in gateway. */
  views: boolean;
  /** Read the config, once per page. A failed read can be tried again. */
  load: () => Promise<void>;
}

/** True for a config that turns the feature on in this page. */
export function featureEnabled(config: McpAppsConfig | null | undefined): boolean {
  return !!config && config.enabled === true;
}

/**
 * True when a Nerve with the feature on shows the views of MCP servers.
 *
 * Behind the sign-in gateway (`hosted`) it shows none: there the session is
 * a cookie that the browser attaches by address, and the feature draws
 * widgets only, which name no address. This is the web UI's switch; the
 * gateway has its own (`shows_views` in `nerve/gateway/mcp_apps_sandbox.py`).
 */
export function viewsShown(enabled: boolean, hosted: boolean = isHosted()): boolean {
  return enabled && !hosted;
}

/** How long the one read may take; a gateway that says nothing by then has the feature off. */
const CONFIG_DEADLINE_MS = 10_000;

let reading: Promise<void> | null = null;

export const useMcpAppsStore = create<McpAppsState>((set) => ({
  enabled: false,
  views: false,

  load: () => {
    reading ??= (async () => {
      try {
        const enabled = featureEnabled(await api.getMcpAppsConfig(AbortSignal.timeout?.(CONFIG_DEADLINE_MS)));
        set({ enabled, views: viewsShown(enabled) });
      } catch {
        // A gateway without this route, and a failed read, are the feature
        // being off. The next call reads again.
        reading = null;
        set({ enabled: false, views: false });
      }
    })();
    return reading;
  },
}));

/** Forget the read, for tests. */
export function resetMcpAppsConfig(): void {
  reading = null;
  useMcpAppsStore.setState({ enabled: false, views: false });
}
