import type {
  BrowserAutomationCommandName,
  BrowserAutomationExecuteResponse,
} from "@getpaseo/protocol/browser-automation/rpc-schemas";
import type { LogicalHost } from "../logical-hosts.js";
import type { WorkerAuthority } from "../paseo-admission.js";
import { requireWorkerWorkspacePath } from "../workspace-automation-gate.js";
import {
  BrowserToolsBroker,
  type BrowserHostClient,
  type BrowserToolsExecuteInput,
} from "./broker.js";

export const WORKER_BROWSER_COMMANDS = [
  "list_tabs",
  "snapshot",
  "click",
  "fill",
  "wait",
  "type",
  "keypress",
  "navigate",
  "back",
  "forward",
  "reload",
  "screenshot",
  "select",
  "hover",
  "drag",
  "scroll",
] as const satisfies readonly BrowserAutomationCommandName[];

const commands = new Set<BrowserAutomationCommandName>(WORKER_BROWSER_COMMANDS);

/** Registered Desktop browser hosts and pending receipts live only in the admitted Pod generation. */
export class WorkerBrowserGrants {
  // A Desktop instance can have multiple sockets. Worker turns address the socket that sent them.
  private readonly broker = new BrowserToolsBroker({ connectionScoped: true });
  private readonly desktops = new Map<WorkerAuthority, { clientId: string; revoke: () => void }>();

  constructor(private readonly host: LogicalHost) {
    host.signal.addEventListener(
      "abort",
      () => {
        for (const desktop of this.desktops.values()) desktop.revoke();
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
    if (command.command === "navigate") {
      let protocol: string | null = null;
      try {
        protocol = new URL(command.args.url).protocol;
      } catch {
        protocol = null;
      }
      if (protocol !== "http:" && protocol !== "https:") {
        throw new Error("Worker browser navigation only supports http and https URLs");
      }
    }
    const cwd = requireWorkerWorkspacePath(await this.host.workspaces.get(workspaceId));
    if (input.cwd !== cwd) throw new Error("The Worker browser workspace changed");
    this.assertOwnerPermission(authority);
    verifyCaller();
    const desktop = this.desktops.get(authority);
    if (!desktop) {
      return this.broker.executeForClient(undefined, { workspaceId, command });
    }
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

  receiveResponse(response: BrowserAutomationExecuteResponse, clientIds: readonly string[]): void {
    this.broker.receiveResponse(response, clientIds);
  }

  private assertOwnerPermission(authority: WorkerAuthority): void {
    if (authority.host !== this.host || !authority.hasPermission("workspace.write")) {
      throw new Error("Worker browser access requires the admitted Host and workspace.write");
    }
  }
}
