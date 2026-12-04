import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { within } from "@testing-library/dom";
import React, { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, test, vi } from "vitest";
import { i18n } from "@/i18n/i18next";
import { HostPaseoToolsRow } from "./paseo-tools-card";

const { patchConfig } = vi.hoisted(() => ({ patchConfig: vi.fn() }));
vi.mock("@/runtime/host-runtime", () => ({ useHostRuntimeIsConnected: () => true }));
vi.mock("@/runtime/host-features", () => ({ useHostFeature: () => true }));
vi.mock("@/hooks/use-daemon-config", () => ({
  useDaemonConfig: () => ({
    config: {
      providers: {
        codex: { enabled: true, paseoTools: { enabled: false, disabledTools: ["future_tool"] } },
        omp: { enabled: true },
      },
    },
    patchConfig,
  }),
}));

test("enabling one Worker tool leaves the other tools and providers alone", async () => {
  vi.stubGlobal("React", React);
  await i18n.changeLanguage("en");
  patchConfig.mockResolvedValue({});
  const container = document.body.appendChild(document.createElement("div"));
  const root = createRoot(container);
  const queryClient = new QueryClient();
  try {
    act(() =>
      root.render(
        <QueryClientProvider client={queryClient}>
          <HostPaseoToolsRow serverId="worker" />
        </QueryClientProvider>,
      ),
    );
    const rows = within(container);
    const create = rows.getByRole("switch", { name: "Codex · Create Worker child" });
    expect(create.getAttribute("aria-checked")).toBe("false");
    expect(
      rows
        .getByRole("switch", { name: "OMP · Read Worker child result" })
        .getAttribute("aria-checked"),
    ).toBe("true");
    act(() => create.click());
    await vi.waitFor(() =>
      expect(patchConfig).toHaveBeenCalledExactlyOnceWith({
        providers: {
          codex: {
            paseoTools: { enabled: true, disabledTools: ["future_tool", "get_agent_result"] },
          },
        },
      }),
    );
  } finally {
    act(() => root.unmount());
    queryClient.clear();
    container.remove();
    vi.unstubAllGlobals();
  }
});
