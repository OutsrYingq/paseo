export {
  classifyHostBrowserRouting,
  extractBrowserProxyTarget,
  isLocalHostConnection,
  isLoopbackBrowserUrl,
  isLoopbackHost,
  shouldOpenUrlInProxiedWorkspaceBrowser,
  type ClassifyHostBrowserRoutingInput,
  type HostBrowserRouting,
} from "./internal/classify";
export {
  ensureHostBrowserProxy,
  installBrowserProxyRendererBridge,
  readHostBrowserRouting,
  shouldRouteWorkspaceUrlToProxiedBrowser,
} from "./internal/bridge";
export { useHostBrowserProxy, type BrowserProxyPaneState } from "./internal/use-host-browser-proxy";
