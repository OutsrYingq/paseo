import { randomUUID } from "node:crypto";
import { BrowserWindow, dialog, session, type Session, type WebContents } from "electron";
import { z } from "zod";

const requestSchema = z.object({
  browserId: z.string().min(1).max(256),
  workspaceId: z.string().min(1).max(256),
  url: z.string().url(),
  connectionLabel: z.string().min(1).max(512),
});

export interface WorkerFixture {
  token: string;
  partition: string;
  host: WebContents;
  session: Session;
  browserId: string;
  workspaceId: string;
  origin: string;
}

const fixturesByToken = new Map<string, WorkerFixture>();
const fixtureSessions = new WeakSet<Session>();
const pendingHosts = new WeakSet<WebContents>();

function fixtureOrigin(rawUrl: string): string | null {
  try {
    const url = new URL(rawUrl);
    if (
      (url.protocol === "http:" || url.protocol === "https:") &&
      (url.hostname === "127.0.0.1" || url.hostname === "[::1]") &&
      url.port &&
      !url.username &&
      !url.password
    ) {
      return url.origin;
    }
  } catch {
    return null;
  }
  return null;
}

export async function approveWorkerFixture(host: WebContents, raw: unknown) {
  const input = requestSchema.parse(raw);
  const origin = fixtureOrigin(input.url);
  if (!origin)
    throw new Error("Enter a loopback fixture URL with an explicit port (127.0.0.1 or [::1]).");
  const window = BrowserWindow.fromWebContents(host);
  if (!window || pendingHosts.has(host))
    throw new Error("Desktop fixture approval is unavailable.");
  pendingHosts.add(host);
  try {
    const { response } = await dialog.showMessageBox(window, {
      type: "warning",
      buttons: ["Cancel", "Allow fixture access"],
      defaultId: 0,
      cancelId: 0,
      message: "Allow Worker agents to use this Desktop browser tab?",
      detail: `${input.connectionLabel}\n${origin}\n\nUse a test fixture without credentials or private data. Its page content and tool results are sent to the Worker host. This tab will reload in an isolated browser session.`,
      noLink: true,
    });
    if (response !== 1 || host.isDestroyed()) return null;
    const token = randomUUID();
    const partition = `paseo-worker-fixture-${token}`;
    const isolated = session.fromPartition(partition, { cache: false });
    await isolated.setProxy({ mode: "direct" });
    if (host.isDestroyed()) return null;
    const fixture: WorkerFixture = {
      token,
      partition,
      host,
      session: isolated,
      browserId: input.browserId,
      workspaceId: input.workspaceId,
      origin,
    };
    const revoke = () => revokeWorkerFixture(host, token);
    host.once("destroyed", revoke);
    isolated.setPermissionCheckHandler(() => false);
    isolated.setPermissionRequestHandler((_contents, _permission, callback) => callback(false));
    isolated.on("will-download", (event) => event.preventDefault());
    isolated.webRequest.onBeforeRequest((details, callback) =>
      callback({
        cancel: !fixturesByToken.has(token) || fixtureOrigin(details.url) !== origin,
      }),
    );
    fixturesByToken.set(token, fixture);
    fixtureSessions.add(isolated);
    return { token, partition };
  } finally {
    pendingHosts.delete(host);
  }
}

export function revokeWorkerFixture(host: WebContents, token: unknown): void {
  if (typeof token === "string" && fixturesByToken.get(token)?.host === host) {
    fixturesByToken.delete(token);
  }
}

export function workerFixtureForToken(hostId: number, token: unknown): WorkerFixture | undefined {
  const fixture = typeof token === "string" ? fixturesByToken.get(token) : undefined;
  return fixture?.host.id === hostId ? fixture : undefined;
}

export function canAttachWorkerFixture(
  host: WebContents,
  partition: string | undefined,
  url: string | undefined,
): boolean {
  if (!partition || !url || !partition.startsWith("paseo-worker-fixture-")) return false;
  const fixture = workerFixtureForToken(host.id, partition.slice("paseo-worker-fixture-".length));
  return fixture?.partition === partition && fixture.origin === fixtureOrigin(url);
}

export function isWorkerFixtureSession(candidate: Session): boolean {
  return fixtureSessions.has(candidate);
}

export function isAllowedWorkerFixtureGuest(fixture: WorkerFixture, guest: WebContents): boolean {
  return (
    fixturesByToken.get(fixture.token) === fixture &&
    guest.session === fixture.session &&
    fixtureOrigin(guest.getURL()) === fixture.origin
  );
}

export function canRegisterWorkerFixture(
  host: WebContents,
  browserId: string,
  workspaceId: string,
  candidate: object,
): boolean {
  for (const fixture of fixturesByToken.values()) {
    if (
      fixture.host === host &&
      fixture.browserId === browserId &&
      fixture.workspaceId === workspaceId &&
      fixture.session === candidate
    )
      return true;
  }
  return false;
}

export function guardWorkerFixtureNavigation(guest: WebContents): void {
  if (!isWorkerFixtureSession(guest.session)) return;
  const prevent = (event: { preventDefault(): void; url: string }) => {
    for (const fixture of fixturesByToken.values()) {
      if (fixture.session === guest.session && fixture.origin === fixtureOrigin(event.url)) return;
    }
    event.preventDefault();
  };
  guest.on("will-navigate", prevent);
  guest.on("will-frame-navigate", prevent);
  guest.on("will-redirect", prevent);
}
