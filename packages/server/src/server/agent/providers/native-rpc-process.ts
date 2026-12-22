import type { ChildProcessWithoutNullStreams } from "node:child_process";
import { terminateWithTreeKill } from "../../../utils/tree-kill.js";
import { WorkerBridgeProcess } from "../../worker-bridge-process.js";

export type NativeRpcProcess = ChildProcessWithoutNullStreams | WorkerBridgeProcess;
export type NativeExitSignal = NodeJS.Signals | number | null;

export function writeNativeRpc(process: NativeRpcProcess, text: string): void {
  if (process instanceof WorkerBridgeProcess) process.writeNative(text);
  else process.stdin.write(text);
}

export async function terminateNativeRpc(
  process: NativeRpcProcess,
  options: Parameters<typeof terminateWithTreeKill>[1],
) {
  if (process instanceof WorkerBridgeProcess) {
    process.stdout.resume();
    process.stderr.resume();
    await process.terminate();
    return;
  }
  return terminateWithTreeKill(process, options);
}
