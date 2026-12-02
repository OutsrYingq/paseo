import { readFile } from "node:fs/promises";
import type { AgentOptions } from "node:https";
import { isIP } from "node:net";
import { checkServerIdentity } from "node:tls";
import type { WorkerBridgeTarget } from "./logical-host-config.js";

const SERVER_AUTH = "1.3.6.1.5.5.7.3.1";

export async function loadWorkerBridgeTlsOptions(
  target: WorkerBridgeTarget,
  signal?: AbortSignal,
): Promise<AgentOptions> {
  const [ca, cert, key] = await Promise.all([
    readFile(target.workerCaFile, { signal }),
    readFile(target.clientCertFile, { signal }),
    readFile(target.clientKeyFile, { signal }),
  ]);
  const expectedUri = `URI:spiffe://agent-platform/worker-bridge/worker/${target.podUid}`;
  return {
    maxCachedSessions: 0,
    ca,
    cert,
    key,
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
