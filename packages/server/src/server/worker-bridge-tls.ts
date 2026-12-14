import { readFile } from "node:fs/promises";
import { Agent, type AgentOptions } from "node:https";
import { isIP } from "node:net";
import { checkServerIdentity } from "node:tls";
import type { WorkerBridgeTarget } from "./logical-host-config.js";
import { MtlsConnectionPool } from "./mtls-connection-pool.js";

const pools = new WeakMap<WorkerBridgeTarget, MtlsConnectionPool>();

export function bindWorkerBridgeTarget(
  target: WorkerBridgeTarget,
  lifetime: AbortSignal,
): WorkerBridgeTarget {
  const bound = { ...target };
  const pool = new MtlsConnectionPool(
    [bound.workerCaFile, bound.clientCertFile, bound.clientKeyFile],
    workerIdentityOptions(bound),
  );
  pools.set(bound, pool);
  if (lifetime.aborted) pool.close();
  else lifetime.addEventListener("abort", () => pool.close(), { once: true });
  return bound;
}

export async function workerBridgeAgent(
  target: WorkerBridgeTarget,
  signal?: AbortSignal,
): Promise<Agent> {
  const pool = pools.get(target);
  if (pool) return pool.get(signal);
  const options = await loadWorkerBridgeTlsOptions(target, signal);
  signal?.throwIfAborted();
  return new Agent({ ...options, keepAlive: false });
}

const SERVER_AUTH = "1.3.6.1.5.5.7.3.1";

async function loadWorkerBridgeTlsOptions(
  target: WorkerBridgeTarget,
  signal?: AbortSignal,
): Promise<AgentOptions> {
  const [ca, cert, key] = await Promise.all([
    readFile(target.workerCaFile, { signal }),
    readFile(target.clientCertFile, { signal }),
    readFile(target.clientKeyFile, { signal }),
  ]);
  return { ...workerIdentityOptions(target), ca, cert, key };
}

function workerIdentityOptions(target: WorkerBridgeTarget): AgentOptions {
  const expectedUri = `URI:spiffe://agent-platform/worker-bridge/worker/${target.podUid}`;
  return {
    maxCachedSessions: 0,
    ...(isIP(target.tlsServerName) ? {} : { servername: target.tlsServerName }),
    rejectUnauthorized: true,
    minVersion: "TLSv1.3",
    maxVersion: "TLSv1.3",
    checkServerIdentity: (_hostname, peer) => {
      // AP requires a SAN. Node's verifier would otherwise fall back to the common name.
      if (checkServerIdentity(target.tlsServerName, { ...peer, subject: {} })) {
        return new Error("Worker bridge TLS hostname verification failed");
      }
      // Node escapes commas in SAN values when rendering subjectaltname.
      const uris = peer.subjectaltname?.split(", ").filter((name) => name.startsWith("URI:"));
      if (
        peer.ca ||
        uris?.length !== 1 ||
        uris[0] !== expectedUri ||
        !peer.ext_key_usage?.includes(SERVER_AUTH)
      ) {
        return new Error("Worker bridge TLS identity verification failed");
      }
      return undefined;
    },
  };
}
