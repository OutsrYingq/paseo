import { Agent } from "node:https";
import { checkServerIdentity, type ConnectionOptions } from "node:tls";

export type WorkerTlsClientOptions = Pick<
  ConnectionOptions,
  "cert" | "key" | "ca" | "pfx" | "passphrase"
>;

export function createWorkerTlsAgent(tls: WorkerTlsClientOptions, fingerprint: string): Agent {
  return new Agent({
    ...tls,
    rejectUnauthorized: true,
    checkServerIdentity(hostname, certificate) {
      return checkServerIdentity(hostname, certificate) ??
        (certificate.fingerprint256 === fingerprint ? undefined : new Error("worker_certificate_mismatch"));
    },
  });
}
