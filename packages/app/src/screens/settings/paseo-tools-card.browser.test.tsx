import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { within } from "@testing-library/dom";
import React, { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, test, vi } from "vitest";
import type { MutableDaemonConfig } from "@getpaseo/protocol/messages";
import { daemonConfigQueryKey } from "@/data/daemon-config";
import { i18n } from "@/i18n/i18next";
import { BrowserToolsRow } from "./browser-tools-card";
import { HostPaseoToolsRow, WorkerToolsRows } from "./paseo-tools-card";

const runtime = vi.hoisted(() => ({
  features: {} as Record<string, boolean>,
  permissions: ["daemon.read", "daemon.manage"],
  patchDaemonConfig: vi.fn(),
}));
vi.mock("@/runtime/host-runtime", () => {
  const client = {
    getLastServerInfoMessage: () => ({ features: runtime.features, permissions: runtime.permissions }),
    patchDaemonConfig: runtime.patchDaemonConfig,
  };
  return {
    useHostRuntimeIsConnected: () => true,
    useHostRuntimeClient: () => client,
    useHostRuntimeSnapshot: () => ({ client }),
  };
});

const config: MutableDaemonConfig = {
  mcp: { injectIntoAgents: false },
  browserTools: { enabled: false },
  autoArchiveAfterMerge: false,
  enableTerminalAgentHooks: false,
  appendSystemPrompt: "",
  metadataGeneration: { providers: [] },
  providers: {
    codex: { enabled: true, paseoTools: { enabled: false, disabledTools: ["future_tool"] } },
    omp: { enabled: true },
  },
};

async function withHostSettings(
  features: Record<string, boolean>,
  check: (container: HTMLElement) => void | Promise<void>,
) {
  vi.stubGlobal("React", React);
  await i18n.changeLanguage("en");
  runtime.features = features;
  runtime.patchDaemonConfig.mockReset();
  const container = document.body.appendChild(document.createElement("div"));
  const root = createRoot(container);
  const queryClient = new QueryClient();
  queryClient.setQueryData(daemonConfigQueryKey("host"), config);
  try {
    act(() =>
      root.render(
        <QueryClientProvider client={queryClient}>
          <HostPaseoToolsRow serverId="host" />
          <BrowserToolsRow serverId="host" />
          <WorkerToolsRows serverId="host" />
        </QueryClientProvider>,
      ),
    );
    await check(container);
  } finally {
    act(() => root.unmount());
    queryClient.clear();
    container.remove();
    vi.unstubAllGlobals();
  }
}

test("stock standalone without settings flags can still save Browser tools and sees write failures", async () => {
  await withHostSettings({}, async (container) => {
    const rows = within(container);
    runtime.patchDaemonConfig.mockRejectedValueOnce(new Error("Disk full"));
    const browser = rows.getByRole("switch", { name: "Enable browser tools" });
    act(() => browser.click());
    await vi.waitFor(() => expect(rows.getByRole("alert").textContent).toBe("Disk full"));
    expect(runtime.patchDaemonConfig).toHaveBeenCalledExactlyOnceWith({ browserTools: { enabled: true } });
    expect(browser.getAttribute("aria-checked")).toBe("false");
    expect(rows.queryByRole("switch", { name: "Codex · Create Worker child" })).toBeNull();
  });
});

test("a Worker without host masters still edits provider policy separately", async () => {
  await withHostSettings({ workerOrchestration: true, browserHosting: false }, async (container) => {
    const rows = within(container);
    runtime.patchDaemonConfig.mockRejectedValueOnce(new Error("Read-only host config"));
    expect(rows.queryByRole("switch", { name: "Enable browser tools" })).toBeNull();
    expect(rows.queryByRole("switch", { name: "Inject Paseo tools" })).toBeNull();
    expect(runtime.patchDaemonConfig).not.toHaveBeenCalled();
    const create = rows.getByRole("switch", { name: "Codex · Create Worker child" });
    act(() => create.click());
    await vi.waitFor(() => expect(rows.getByRole("alert").textContent).toBe("Read-only host config"));
    expect(runtime.patchDaemonConfig).toHaveBeenCalledExactlyOnceWith({
      providers: {
        codex: { paseoTools: { enabled: true, disabledTools: ["future_tool", "get_agent_result"] } },
      },
    });
    expect(create.getAttribute("aria-checked")).toBe("false");
  });
});

test("explicit lack of browser settings support is not treated as an omitted legacy flag", async () => {
  await withHostSettings({ browserToolsSetting: false }, (container) => {
    const rows = within(container);
    expect(rows.queryByRole("switch", { name: "Enable browser tools" })).toBeNull();
    expect(rows.getByText(/this host does not support this setting/i)).toBeTruthy();
    expect(runtime.patchDaemonConfig).not.toHaveBeenCalled();
  });
});
