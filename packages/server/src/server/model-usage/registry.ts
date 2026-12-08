import type { ModelUsageObserver } from "./observation.js";

const prefix = "paseo_model_";
const valid = (n: number | undefined): n is number =>
  n !== undefined && Number.isSafeInteger(n) && n >= 0;

function label(value: string): string {
  return value.replaceAll("\\", "\\\\").replaceAll('"', '\\"').replaceAll("\n", "\\n");
}

export class ModelUsageRegistry {
  // LRU bounds process memory even when ephemeral agents are continually created.
  private readonly groups = new Map<string, Map<string, number>>();

  observer(workerId: string, runtime: "codex" | "omp"): ModelUsageObserver {
    const scope = `worker_id="${label(workerId)}",runtime="${runtime}"`;
    return (call) => {
      const labels = `${scope},agent_id="${label(call.agentId)}",model="${label(call.model)}"`;
      let counters = this.groups.get(labels);
      if (counters) this.groups.delete(labels);
      else {
        if (this.groups.size >= 10000) {
          const oldest = this.groups.keys().next();
          if (!oldest.done) this.groups.delete(oldest.value);
        }
        counters = new Map();
      }
      this.groups.set(labels, counters);
      const add = (name: string, value: number | undefined) => {
        if (valid(value)) counters.set(name, (counters.get(name) ?? 0) + value);
      };
      add('calls_total|outcome="' + call.outcome + '"', 1);
      add('tokens_total|kind="input"', call.inputTokens);
      add('tokens_total|kind="output"', call.outputTokens);
      add('tokens_total|kind="cache_read"', call.cacheReadTokens);
      add('tokens_total|kind="cache_write"', call.cacheWriteTokens);
      if (
        valid(call.cacheReadTokens) &&
        valid(call.inputTokens) &&
        call.cacheReadTokens <= call.inputTokens
      ) {
        add('cache_eligible_tokens_total|kind="read"', call.cacheReadTokens);
        add('cache_eligible_tokens_total|kind="input"', call.inputTokens);
        add("cache_eligible_calls_total", 1);
      }
    };
  }

  render(): string {
    const families = new Map<string, string[]>();
    for (const [labels, counters] of this.groups) {
      for (const [key, count] of counters) {
        const [family, extra] = key.split("|");
        let lines = families.get(family);
        if (!lines) {
          lines = ["# TYPE " + prefix + family + " counter"];
          families.set(family, lines);
        }
        lines.push(prefix + family + "{" + labels + (extra ? "," + extra : "") + "} " + count);
      }
    }
    return Array.from(families.values(), (lines) => lines.join("\n")).join("\n") + "\n";
  }
}
