# Ad-hoc daemon testing

Spin up an isolated in-process daemon test harness without touching the main daemon on port 6767.

This is for test code only. Executable daemon processes must start through
`scripts/supervisor-entrypoint.ts` or `dist/scripts/supervisor-entrypoint.js`;
do not use `createPaseoDaemon` as a product launch path.

## Quick start

```typescript
import os from "node:os";
import path from "node:path";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import pino from "pino";
import { createPaseoDaemon } from "./bootstrap.js";
import { DaemonClient } from "./test-utils/daemon-client.js";

const logger = pino({ level: "warn" });
const paseoHomeRoot = await mkdtemp(path.join(os.tmpdir(), "paseo-test-"));
const paseoHome = path.join(paseoHomeRoot, ".paseo");
await mkdir(paseoHome, { recursive: true });
const staticDir = await mkdtemp(path.join(os.tmpdir(), "paseo-static-"));

const daemon = await createPaseoDaemon(
  {
    listen: "127.0.0.1:0", // OS picks a free port
    paseoHome,
    corsAllowedOrigins: [],
    hostnames: true,
    mcpEnabled: false,
    staticDir,
    mcpDebug: false,
    agentClients: {},
    agentStoragePath: path.join(paseoHome, "agents"),
    relayEnabled: false,
    relayEndpoint: "relay.paseo.sh:443",
    appBaseUrl: "https://app.paseo.sh",
    // Add custom config here, e.g.:
    // providerOverrides: { ... },
  },
  logger,
);

await daemon.start();
const target = daemon.getListenTarget();
const port = target!.type === "tcp" ? target!.port : null;

const client = new DaemonClient({
  url: `ws://127.0.0.1:${port}/ws`,
  appVersion: "0.1.70", // see gotcha #1
});
await client.connect();
await client.fetchAgents({ subscribe: {} });

// ... do your testing ...

await client.close();
await daemon.stop();
await rm(paseoHomeRoot, { recursive: true, force: true });
await rm(staticDir, { recursive: true, force: true });
```

Run with:

```bash
npx tsx packages/server/src/server/your-script.ts
```

## Using the test helper

For simpler cases, `createTestPaseoDaemon` + `DaemonClient` handles temp dirs and port selection:

```typescript
import { createTestPaseoDaemon } from "./test-utils/paseo-daemon.js";
import { DaemonClient } from "./test-utils/daemon-client.js";

const daemon = await createTestPaseoDaemon();
const client = new DaemonClient({
  url: `ws://127.0.0.1:${daemon.port}/ws`,
  appVersion: "0.1.70",
});
await client.connect();
await client.fetchAgents({ subscribe: {} });

// ... test ...

await client.close();
await daemon.close(); // stops daemon + cleans up temp dirs
```

The test helper does **not** expose `providerOverrides`. In test harnesses, use `createPaseoDaemon` directly when you need it (see quick start above).

## Common client methods

```typescript
// Provider discovery
const snapshot = await client.getProvidersSnapshot({ cwd: "/tmp" });
const models = await client.listProviderModels("claude");
const modes = await client.listProviderModes("claude");

// Agent lifecycle
const agent = await client.createAgent({ provider: "claude", cwd: "/tmp" });
await client.sendMessage(agent.id, "Hello");
const updated = await client.waitForAgentUpsert(agent.id, (s) => s.status === "idle");
```

## Gotchas

### 1. appVersion gates provider visibility

The daemon hides non-legacy providers (anything other than claude, codex, opencode) from clients that don't send an `appVersion >= 0.1.45`. The `DaemonClient` sends no version by default, so custom providers like ACP-based ones will be invisible in snapshot responses.

Always pass `appVersion`:

```typescript
const client = new DaemonClient({
  url: `ws://127.0.0.1:${port}/ws`,
  appVersion: "0.1.70",
});
```

### 2. Provider snapshots are async

After the daemon starts, providers are probed in the background. The first `getProvidersSnapshot()` call will likely return `status: "loading"` for most providers. Poll until the provider you care about is no longer loading:

```typescript
let snapshot = await client.getProvidersSnapshot({ cwd: "/tmp" });
for (let i = 0; i < 20; i++) {
  const entry = snapshot.entries.find((e) => e.provider === "gemini");
  if (entry && entry.status !== "loading") break;
  await new Promise((r) => setTimeout(r, 2_000));
  snapshot = await client.getProvidersSnapshot({ cwd: "/tmp" });
}
```

### 3. fetchAgents is required before most operations

Call `client.fetchAgents()` after connecting. The daemon session expects this handshake before it processes other requests — without it, messages like `get_providers_snapshot_request` will silently hang.

### 4. listen: "127.0.0.1:0" for port allocation

Always use port `0` so the OS picks a free port. Never hardcode a port — it will collide with the main daemon or other test runs.

### 5. Script must live inside packages/server

The test utilities use relative imports through the TypeScript project. Place your script somewhere under `packages/server/src/` and import from there. Scripts outside the repo will fail with module resolution errors.

### 6. Cleanup on failure

Wrap your test logic in try/finally to ensure the daemon stops and temp dirs are cleaned up, even if an assertion fails:

```typescript
try {
  // ... test logic ...
} finally {
  await client.close();
  await daemon.stop().catch(() => undefined);
  await rm(paseoHomeRoot, { recursive: true, force: true });
}
```

### 7. ACP providers spawn real processes

When testing ACP providers (e.g., Gemini with `extends: "acp"`), the daemon will spawn real processes to probe for models and modes. The binary must be installed and on PATH. Probing can take 5-15 seconds depending on the provider.

## Logical Hosts backed by resident Workers

In a Central daemon startup environment, give every Worker-backed entry in
`PASEO_LOGICAL_HOSTS` its own `workerBridge` binding. Keep the existing `host`,
`scope`, `serverId`, `hostname`, and `passwordEnv` fields. Set the password in
the named environment variable and preserve each Host authority at the proxy.

```json
{
  "url": "wss://worker-a.example.test:4601/v1/process",
  "podUid": "worker-a",
  "tlsServerName": "worker-a.example.test",
  "workerCaFile": "/path/to/worker-ca.pem",
  "clientCertFile": "/path/to/central-client.pem",
  "clientKeyFile": "/path/to/central-client.key"
}
```

The Worker certificate needs a matching DNS or IP SAN, `serverAuth`, and
`spiffe://agent-platform/worker-bridge/worker/<podUid>` as its only URI SAN.
The Worker must trust the CA that issued the Central client certificate. Each
Host needs its own Worker identity and its own registered workspace records.
Register each existing workspace with its absolute POSIX path on that Worker.

The stock SDK can list directories and preview files on a Worker Host. Register
the requested `cwd` exactly as stored in that Host's active workspace registry.
The bridge serves file reads on the same mTLS authority as the process route.
For a smoke test, put different files at the same registered `cwd` on both
Workers, then confirm each SDK connection sees its own files. Directory listings
are limited to 512 entries and file reads to 1 MiB. SDK `readFile` receives
non-text bytes through the existing binary channel.

Provider configuration comes from that Host's persisted settings. Enable `omp`
in those settings to use standard OMP.
Use provider snapshots or model listings to observe Worker availability. The
legacy `list_available_providers_request` is unavailable on Worker Hosts.

The launch kinds are `codex-app-server` and `omp-rpc-ui`. The reference lab used
AP candidate `ca7be53b44721116b75d7550233b6fb0fdea5077` (Actions run
`46640628461`), Codex `0.169.0`, standard OMP `19.1.1`, and Bun `1.4.4`. Mount
the extension generated by `createOmpBackgroundWorkExtensionFile()` read-only
at `/opt/paseo-worker-assets/paseo-background-work.mjs` on the Worker. OMP
`START_FAILED invalid_launch` can mean invalid startup parameters or an issue
with that projected extension.

For an offline smoke test, provision two Workers with distinct certificates,
model routes, and disposable state. Register the same workspace ID and POSIX
path under both Hosts. Connect two stock SDK clients to the same Central with
the corresponding authorities and passwords. On both, list the provider's
models, create an agent in the registered workspace, subscribe to its
timeline, and send a prompt. Assert the distinct model routes, incremental
text, and terminal turn status. Repeat with the other provider. For the
missing-extension case, leave that file unmounted on one Worker and check
that OMP creation fails without publishing an agent.

For a Worker-backed Codex image smoke test, send a synthetic PNG using stock
SDK `sendAgentMessage` with `images: [{ data, mimeType }]`. The Worker path
accepts four images per message and 1 MiB per image. Use standard base64 with
`image/png`, `image/jpeg`, `image/webp`, or `image/gif`. Invalid images are
rejected before dispatch. Queued image messages open separate turns in
admission order. A later direct prompt first delivers any earlier groups
that need separate provider requests. With `interrupt`, the first group can
interrupt the running turn. Each new turn finishes before the next prompt is sent.
Check that the offline model request contains `input_image` with the exact data
URL, the same native turn completes, and the SDK returns to `idle`.

A Central-to-Worker disconnect can leave the last turn's outcome unknown.
AP v1 ends the process when the link is lost. After sending `START`, Central
requires both stream EOFs and `FINISHED` before it reports a successful
explicit close. The ordinary SDK receipt handles duplicate message IDs.
A saved native session on the same Worker may be resumed in a new process.

On a cold start, Central uses the workspace path currently registered for the
Host. Archived workspaces and workspaces with automation blocked cannot start
a remote session. A cold SDK `resumeAgent` can set the model, mode, or thinking
level. An open or opening agent rejects these overrides. Command listings use
an existing agent on the selected Host.

The daemon's idle runtime cleanup setting also applies to Worker-backed agents.
Cleanup uses the same hour-long idle interval, evaluates pending work within
each Host, and keeps the registered agent available for a later resume.

### Replace a Worker Pod without restarting Central

Keep the Host entry and its `workerBridge` declaration. Add
`"workerBridgeTargetFile": "/absolute/private/host-b/target.json"` to the same
entry. Give each file-backed Host a separate projection. Central rejects shared
configured paths. AP must also keep the projections separate through mounts and
symlinks.

Project the file read-only into Central. Publish through a single writer using
atomic replacement. Its entire content is `{"target":null}` while the Host has
no execution target, or `{"target":{...}}` with the complete `workerBridge`
object above for the current Pod. Keep the file at most 32 KiB. Project the
replacement Pod's TLS files before publishing its target. Publish `null` during
release and stop the old Pod before publishing the replacement.

Each new native process launch reads this file once. A missing or invalid file
fails the launch, as does `null`. Existing native streams follow the old Pod's
v1 close or disconnect semantics. After replacement, use native history and
cold resume for closed agents whose native state is on the replacement's
volume. Refresh the provider snapshot explicitly to see the new catalog.

Run the rotation, image delivery, and binary file checks with Linux Docker and
OpenSSL 3. The candidate below was published by the AP `develop` push at
`29f3e54c4c6093c9efae052a4a1b480b3a42b52b` and serves `/v1/workspace/file`.
Use GHCR package-read access to pull the Linux amd64 image before running the
test, which uses `--pull=never`. Build Paseo's workspace dependencies if they
are missing or stale.
[AP candidate publish job](https://github.com/lorelum/agent-platform/actions/runs/46824179672/job/143266099967)

```sh
image=ghcr.io/lorelum/agent-platform/resident-bridge-candidate@sha256:a039a66c2e922499158fb1a5aa8ab49cfc37fbea358a0154ed56312e0a5bea17
docker pull --platform linux/amd64 "$image"
npm run build:server-deps
PASEO_TEST_WORKER_BRIDGE_IMAGE="$image" \
  npm exec --workspace=@getpaseo/server -- vitest run \
  src/server/logical-host-config.test.ts src/server/worker-bridge-process.test.ts \
  src/server/worker-host-runtime.local.e2e.test.ts --bail=1
```

The test starts local bridge containers on ephemeral loopback ports. The
containers use `SYS_ADMIN` and an unconfined seccomp profile for the candidate's
Bubblewrap launch. The test generates disposable TLS material and substitutes
a deterministic Codex app-server fixture. Both B generations use the same
temporary native state directory.
