import { expect, it } from "vitest";
import { ModelUsageRegistry } from "./registry.js";

it("isolates agents and excludes unreported cache reads from the cache-rate denominator", () => {
  const registry = new ModelUsageRegistry();
  const omp = registry.observer("worker-a", "omp");
  const call = { agentId: "agent-a", model: "m", outcome: "succeeded" } as const;
  omp({ ...call, inputTokens: 100, cacheReadTokens: 25 });
  omp({ ...call, inputTokens: 20, cacheReadTokens: 0 });
  omp({ ...call, inputTokens: 80 });
  omp({ ...call, agentId: "agent-b", inputTokens: 45, cacheReadTokens: 15 });
  registry.observer("worker-b", "codex")({ ...call, inputTokens: 160 });
  const text = registry.render();
  const a = 'worker_id="worker-a",runtime="omp",agent_id="agent-a",model="m"';
  expect(text).toContain("paseo_model_calls_total{" + a + ',outcome="succeeded"} 3\n');
  expect(text).toContain("paseo_model_tokens_total{" + a + ',kind="input"} 200\n');
  expect(text).toContain("paseo_model_cache_eligible_tokens_total{" + a + ',kind="input"} 120\n');
  expect(text).toContain("paseo_model_cache_eligible_tokens_total{" + a + ',kind="read"} 25\n');
  expect(text).toContain("paseo_model_cache_eligible_calls_total{" + a + "} 2\n");
});
