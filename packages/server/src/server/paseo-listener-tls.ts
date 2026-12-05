import { readFile, realpath } from "node:fs/promises";
import type { ServerOptions } from "node:https";
import { dirname, join } from "node:path";
import { createSecureContext } from "node:tls";

export async function loadCentralListenerTLS(directory: string): Promise<ServerOptions> {
  const readKeyPair = async (certPath: string) => {
    const [cert, key] = await Promise.all([
      readFile(certPath),
      readFile(join(dirname(certPath), "tls.key")),
    ]);
    return { cert, key };
  };
  const certificate = join(directory, "tls.crt");
  // Kubernetes projects each Secret revision in a new directory. Resolve the certificate
  // first, then read both files from that revision so rotation cannot mix a key and leaf.
  const initialPath = await realpath(certificate);
  const initialPair = await readKeyPair(initialPath);
  let cached = { path: initialPath, context: createSecureContext(initialPair) };
  const currentContext = async () => {
    const path = await realpath(certificate);
    if (path !== cached.path) {
      cached = { path, context: createSecureContext(await readKeyPair(path)) };
    }
    return cached.context;
  };
  return {
    ...initialPair,
    minVersion: "TLSv1.2",
    async SNICallback(_name, callback) {
      let context;
      try {
        context = await currentContext();
      } catch {
        callback(new Error("Central TLS certificate is unavailable"));
        return;
      }
      callback(null, context);
    },
  };
}
