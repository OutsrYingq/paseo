import { expect, test } from "vitest";
import { OrchestrationSkillsOperationSchema } from "./remote-orchestration-skills.js";

test("resident skills operations cannot accept a caller-supplied filesystem target", () => {
  const operation = {
    kind: "orchestration.skills",
    request: { type: "agent.skills.uninstall.request", requestId: "uninstall" },
  };

  expect(OrchestrationSkillsOperationSchema.safeParse(operation).success).toBe(true);
  expect(
    OrchestrationSkillsOperationSchema.safeParse({ ...operation, path: "/outside" }).success,
  ).toBe(false);
  expect(
    OrchestrationSkillsOperationSchema.safeParse({
      ...operation,
      request: { ...operation.request, path: "/outside" },
    }).success,
  ).toBe(false);
  expect(
    OrchestrationSkillsOperationSchema.safeParse({
      ...operation,
      request: { type: "filesystem.delete.request", requestId: "delete", path: "/outside" },
    }).success,
  ).toBe(false);
});
