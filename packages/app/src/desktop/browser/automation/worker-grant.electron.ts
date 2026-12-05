import { useSyncExternalStore } from "react";
import { WORKER_BROWSER_COMMANDS } from "@getpaseo/protocol/browser-automation/rpc-schemas";
import { getDesktopHost } from "@/desktop/host";
import { getHostRuntimeStore, type HostRuntimeSnapshot } from "@/runtime/host-runtime";
import { collectAllTabs, useWorkspaceLayoutStore } from "@/stores/workspace-layout-store";
import { buildWorkspaceTabPersistenceKey } from "@/workspace-tabs/model";
import { useBrowserStore } from "../store";

interface Grant {
  browserId: string;
  partition: string;
  revoke(): void;
}

const grants = new Map<string, Grant>();
const listeners = new Set<() => void>();
const subscribe = (changed: () => void) => {
  listeners.add(changed);
  return () => {
    listeners.delete(changed);
  };
};

export function useWorkerFixtureGrant(serverId: string): Grant | undefined {
  return useSyncExternalStore(subscribe, () => grants.get(serverId));
}

export async function grantWorkerFixture(input: {
  snapshot: HostRuntimeSnapshot;
  workspaceId: string;
  browserId: string;
  url: string;
  cwd: string | null;
}): Promise<void> {
  const { snapshot, workspaceId, browserId, url } = input;
  const { client, serverId, activeConnection, activeConnectionId, connectionEpoch } = snapshot;
  const desktop = requireWorkerFixtureBridge();
  const info = client?.getLastServerInfoMessage();
  if (
    !client ||
    info?.serverId !== serverId ||
    !info.features?.workerBrowserHosting ||
    !info.permissions?.includes("workspace.write") ||
    !activeConnectionId ||
    !activeConnection ||
    activeConnection.type === "routed"
  ) {
    throw new Error("Select an admitted Worker connection with workspace.write.");
  }
  if (grants.has(serverId))
    throw new Error("Revoke this connection's existing fixture grant first.");
  const runtime = getHostRuntimeStore();
  const workspaceKey = buildWorkspaceTabPersistenceKey({ serverId, workspaceId });
  if (!workspaceKey) throw new Error("This tab must belong to a Worker workspace.");
  const isCurrent = () => {
    const current = runtime.getSnapshot(serverId);
    const layout = useWorkspaceLayoutStore.getState().layoutByWorkspace[workspaceKey];
    return (
      client.isConnected &&
      current?.client === client &&
      current.activeConnectionId === activeConnectionId &&
      current.connectionEpoch === connectionEpoch &&
      layout &&
      collectAllTabs(layout.root).some(
        ({ target }) => target.kind === "browser" && target.browserId === browserId,
      )
    );
  };
  if (!isCurrent()) throw new Error("The selected connection or tab changed.");
  const fixture = await desktop.approveWorkerFixture({
    workspaceId,
    browserId,
    url,
    connectionLabel: `${serverId} · ${activeConnection.endpoint}`,
  });
  if (!fixture) return;
  const { token, partition } = fixture;
  if (!isCurrent() || grants.has(serverId)) {
    await desktop.revokeWorkerFixture(token);
    throw new Error("The selected connection or tab changed during approval.");
  }

  const revokeFixture = desktop.revokeWorkerFixture;
  const execute = desktop.executeAutomationCommand;
  const stopWatching: Array<() => void> = [];
  const observation = client.registerBrowserHost({
    hostKind: "desktop app",
    supportedCommands: [...WORKER_BROWSER_COMMANDS],
    workerGrant: { workspaceId, browserId },
  });
  const grant: Grant = {
    browserId,
    partition,
    revoke() {
      if (grants.get(serverId) !== grant) return;
      grants.delete(serverId);
      for (const stop of stopWatching) stop();
      void revokeFixture(token).catch(console.warn);
      void observation.release().catch(console.warn);
      useBrowserStore.getState().updateBrowser(browserId, { url: "about:blank" });
      for (const changed of listeners) changed();
    },
  };
  grants.set(serverId, grant);
  useBrowserStore.getState().updateBrowser(browserId, { url });
  for (const changed of listeners) changed();

  const verify = () => {
    if (!isCurrent()) grant.revoke();
  };
  stopWatching.push(
    runtime.subscribe(serverId, verify),
    useWorkspaceLayoutStore.subscribe(verify),
    client.subscribeConnectionStatus(verify),
    client.on("workspace_update", ({ payload }) => {
      if (
        payload.kind === "remove"
          ? payload.id === workspaceId
          : payload.workspace.id === workspaceId &&
            (payload.workspace.setupStatus === "blocked" ||
              !!payload.workspace.archivingAt ||
              (!!input.cwd &&
                !!payload.workspace.workspaceDirectory &&
                payload.workspace.workspaceDirectory !== input.cwd))
      ) {
        grant.revoke();
      }
    }),
    observation.subscribe({
      snapshot: () => {},
      error: () => grant.revoke(),
      update: async (request) => {
        if (
          request.type !== "browser.automation.execute.request" ||
          grants.get(serverId) !== grant ||
          !isCurrent() ||
          request.workspaceId !== workspaceId
        )
          return;
        const payload = await execute(request, token).catch(() => ({
          requestId: request.requestId,
          ok: false as const,
          error: {
            code: "browser_unknown_error" as const,
            message: "Desktop fixture execution failed",
            retryable: false,
          },
        }));
        if (grants.get(serverId) === grant && isCurrent()) {
          client.sendBrowserAutomationExecuteResponse({
            type: "browser.automation.execute.response",
            payload,
          });
        }
      },
    }),
  );
  try {
    await observation.ready;
  } catch (error) {
    grant.revoke();
    throw error;
  }
}

function requireWorkerFixtureBridge() {
  const browser = getDesktopHost()?.browser;
  if (
    !browser?.approveWorkerFixture ||
    !browser.revokeWorkerFixture ||
    !browser.executeAutomationCommand
  ) {
    throw new Error("Update the Desktop app to grant fixture access.");
  }
  return {
    approveWorkerFixture: browser.approveWorkerFixture,
    revokeWorkerFixture: browser.revokeWorkerFixture,
    executeAutomationCommand: browser.executeAutomationCommand,
  };
}
