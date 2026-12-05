import {
  WORKER_BROWSER_COMMANDS,
  type BrowserAutomationCommandName,
  type BrowserAutomationExecuteResponse,
} from "@getpaseo/protocol/browser-automation/rpc-schemas";
import type { LogicalHost } from "../logical-hosts.js";
import type { WorkerAuthority } from "../paseo-admission.js";
import { requireWorkerWorkspacePath } from "../workspace-automation-gate.js";
import {
  BrowserToolsBroker,
  type BrowserHostClient,
  type BrowserToolsExecuteInput,
} from "./broker.js";

const commands = new Set<BrowserAutomationCommandName>(WORKER_BROWSER_COMMANDS);

interface Grant {
  authority: WorkerAuthority;
  clientId: string;
  browserId: string;
  cwd: string;
  revoke: () => void;
}

/** Grants and pending browser receipts live only in the admitted Pod generation. */
export class WorkerBrowserGrants {
  // A Desktop instance can have multiple sockets. Worker turns address the socket that sent them.
  private readonly broker = new BrowserToolsBroker({ connectionScoped: true });
  private readonly byWorkspace = new Map<string, Set<Grant>>();
  private readonly desktops = new Map<WorkerAuthority, { clientId: string; revoke: () => void }>();

  constructor(private readonly host: LogicalHost) {
    const stop = host.workspaces.subscribeToMutations(({ workspaceId, workspace }) => {
      const grants = this.byWorkspace.get(workspaceId);
      if (!grants) return;
      for (const grant of grants) {
        if (
          !workspace ||
          workspace.archivedAt ||
          workspace.untrustedSource ||
          workspace.cwd !== grant.cwd
        ) {
          grant.revoke();
        }
      }
    });
    host.signal.addEventListener(
      "abort",
      () => {
        stop();
        for (const desktop of this.desktops.values()) desktop.revoke();
        for (const grants of this.byWorkspace.values()) {
          for (const grant of grants) grant.revoke();
        }
      },
      { once: true },
    );
  }

  registerDesktop(authority: WorkerAuthority, client: BrowserHostClient, signal: AbortSignal) {
    this.assertOwnerPermission(authority);
    signal.throwIfAborted();
    this.desktops.get(authority)?.revoke();
    const unregister = this.broker.registerClient(client);
    const revoke = () => {
      if (this.desktops.get(authority)?.revoke !== revoke) return;
      this.desktops.delete(authority);
      signal.removeEventListener("abort", revoke);
      unregister();
    };
    this.desktops.set(authority, { clientId: client.id, revoke });
    signal.addEventListener("abort", revoke, { once: true });
    return revoke;
  }

  async register(
    authority: WorkerAuthority,
    input: { workspaceId: string; browserId: string },
    client: BrowserHostClient,
    signal: AbortSignal,
  ): Promise<() => void> {
    this.assertOwnerPermission(authority);
    const cwd = requireWorkerWorkspacePath(await this.host.workspaces.get(input.workspaceId));
    this.assertOwnerPermission(authority);
    signal.throwIfAborted();
    let grants = this.byWorkspace.get(input.workspaceId);
    if (!grants) this.byWorkspace.set(input.workspaceId, (grants = new Set()));
    if ([...grants].some((grant) => grant.authority === authority)) {
      throw new Error("Revoke this connection’s existing browser grant first");
    }
    const unregister = this.broker.registerClient(client);
    const grant: Grant = {
      authority,
      clientId: client.id,
      browserId: input.browserId,
      cwd,
      revoke: () => {
        if (!grants.delete(grant)) return;
        signal.removeEventListener("abort", grant.revoke);
        if (!grants.size) this.byWorkspace.delete(input.workspaceId);
        unregister();
      },
    };
    grants.add(grant);
    signal.addEventListener("abort", grant.revoke, { once: true });
    return grant.revoke;
  }

  async execute(
    authority: WorkerAuthority,
    input: BrowserToolsExecuteInput,
    verifyCaller: () => void,
  ) {
    this.assertOwnerPermission(authority);
    const { workspaceId, command } = input;
    if (!workspaceId || !commands.has(command.command)) {
      throw new Error("This browser command is unavailable to Worker agents");
    }
    const cwd = requireWorkerWorkspacePath(await this.host.workspaces.get(workspaceId));
    if (input.cwd !== cwd) throw new Error("The Worker browser workspace changed");
    this.assertOwnerPermission(authority);
    verifyCaller();
    const desktop = this.desktops.get(authority);
    if (desktop) {
      const receipt = await this.broker.executeForClient(desktop.clientId, {
        workspaceId,
        command,
      });
      const currentCwd = requireWorkerWorkspacePath(await this.host.workspaces.get(workspaceId));
      this.assertOwnerPermission(authority);
      verifyCaller();
      if (this.desktops.get(authority) !== desktop || currentCwd !== cwd) {
        throw new Error("The Worker browser connection or workspace changed");
      }
      return receipt;
    }
    const grants = this.byWorkspace.get(workspaceId);
    if (grants && grants.size > 1) {
      throw new Error("Multiple Desktop clients granted access. Revoke all but the selected grant");
    }
    const grant = grants?.values().next().value;
    if (!grant || grant.authority !== authority || grant.cwd !== cwd) {
      return this.broker.executeForClient(undefined, { workspaceId, command });
    }
    if ("browserId" in command.args && command.args.browserId !== grant.browserId) {
      throw new Error("This browser tab is outside the Worker browser grant");
    }
    const receipt = await this.broker.executeForClient(grant.clientId, { workspaceId, command });
    this.assertOwnerPermission(authority);
    verifyCaller();
    if (grants?.size !== 1 || !grants.has(grant)) {
      throw new Error("The Desktop browser grant changed before the command completed");
    }
    return receipt;
  }

  receiveResponse(response: BrowserAutomationExecuteResponse, clientIds: readonly string[]): void {
    this.broker.receiveResponse(response, clientIds);
  }

  private assertOwnerPermission(authority: WorkerAuthority): void {
    if (authority.host !== this.host || !authority.hasPermission("workspace.write")) {
      throw new Error("Worker browser access requires the admitted Host and workspace.write");
    }
  }
}
