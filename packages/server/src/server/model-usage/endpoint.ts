import { createServer } from "node:http";
import { ModelUsageRegistry } from "./registry.js";

/** Constructed only by Central when its private scrape port is configured. */
export function createModelUsageEndpoint(setting: string | undefined) {
  if (setting === undefined) return undefined;
  const port = Number(setting);
  if (!/^\d+$/.test(setting) || port < 1 || port > 65535) {
    throw new Error("PASEO_MODEL_METRICS_PORT must be a TCP port between 1 and 65535");
  }
  const registry = new ModelUsageRegistry();
  const server = createServer((req, res) => {
    if (req.method !== "GET" || req.url !== "/metrics") {
      res.writeHead(404).end();
      return;
    }
    res.writeHead(200, { "Content-Type": "text/plain; version=0.0.4; charset=utf-8" });
    res.end(registry.render());
  });
  return {
    registry,
    start: () =>
      new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(port, "0.0.0.0", () => {
          server.off("error", reject);
          resolve();
        });
      }),
    close: async () => {
      if (!server.listening) return;
      await new Promise<void>((resolve) => {
        server.close(() => resolve());
        server.closeAllConnections();
      });
    },
  };
}
