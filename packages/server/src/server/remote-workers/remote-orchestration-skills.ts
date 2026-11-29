import type { Logger } from "pino";
import { z } from "zod";
import type { DaemonConfigStore } from "../daemon-config-store.js";
import {
  dispatchOrchestrationSkillsRequest,
  OrchestrationSkillsRequestSchema,
  type OrchestrationSkillsRequest,
  type OrchestrationSkillsResult,
} from "../orchestration-skills/dispatch.js";
import { createOrchestrationSkills } from "../orchestration-skills/index.js";

export {
  OrchestrationSkillsRequestSchema,
  OrchestrationSkillsResultSchema,
  type OrchestrationSkillsRequest,
  type OrchestrationSkillsResult,
} from "../orchestration-skills/dispatch.js";

export const OrchestrationSkillsOperationSchema = z
  .object({
    kind: z.literal("orchestration.skills"),
    request: OrchestrationSkillsRequestSchema,
  })
  .strict();

export function createResidentOrchestrationSkills(options: {
  configStore: DaemonConfigStore;
  logger: Logger;
}): (request: OrchestrationSkillsRequest) => Promise<OrchestrationSkillsResult> {
  const skills = createOrchestrationSkills(options.configStore);
  void skills.autoUpdate().catch((error) => {
    options.logger.error({ err: error }, "Failed to maintain orchestration skills at startup");
  });
  return (request) => dispatchOrchestrationSkillsRequest(skills, request);
}
