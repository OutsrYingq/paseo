import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, sep } from "node:path";
import { expect, test } from "vitest";
import { readWorkerBridgeTarget, resolveLogicalHostConfigs } from "./logical-host-config.js";

const workerBridge = {
  url: "wss://a.test/v1/process",
  podUid: "a",
  tlsServerName: "a.test",
  workerCaFile: "worker-ca.pem",
  clientCertFile: "client.pem",
  clientKeyFile: "client.key",
};
const host = {
  host: "a.test",
  serverId: "srv_a",
  scope: "a",
  hostname: "A",
  passwordEnv: "TEST_A",
};
const targetFile = join(tmpdir(), "target.json");
const resolve = (...entries: object[]) =>
  resolveLogicalHostConfigs({
    PASEO_LOGICAL_HOSTS: JSON.stringify(entries),
    TEST_A: "a",
    TEST_B: "b",
  });

test("requires an absolute, per-Host target path backed by a Worker declaration", () => {
  const dynamic = { ...host, workerBridge, workerBridgeTargetFile: targetFile };
  expect(() => resolve({ ...dynamic, workerBridge: undefined })).toThrow(/requires workerBridge/);
  expect(() => resolve({ ...dynamic, workerBridgeTargetFile: "target.json" })).toThrow();
  expect(() =>
    resolve(dynamic, {
      ...dynamic,
      host: "b.test",
      serverId: "srv_b",
      scope: "b",
      passwordEnv: "TEST_B",
      workerBridge: { ...workerBridge, podUid: "b", url: "wss://b.test/v1/process" },
      workerBridgeTargetFile: `${tmpdir()}${sep}.${sep}target.json`,
    }),
  ).toThrow(/distinct Worker bridge target files/);
});

test("reading the projected target enforces its size and envelope", async () => {
  const dir = await mkdtemp(join(tmpdir(), "paseo-worker-target-"));
  const file = join(dir, "target.json");
  try {
    await expect(readWorkerBridgeTarget(file)).rejects.toThrow(/unavailable.*cannot read/);
    await writeFile(file, JSON.stringify(workerBridge));
    await expect(readWorkerBridgeTarget(file)).rejects.toThrow(/unavailable.*invalid target file/);
    await writeFile(file, JSON.stringify({ target: workerBridge }) + " ".repeat(32 * 1024));
    await expect(readWorkerBridgeTarget(file)).rejects.toThrow(/unavailable.*cannot read/);
    await writeFile(file, JSON.stringify({ target: workerBridge }));
    await expect(readWorkerBridgeTarget(file)).resolves.toEqual(workerBridge);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
