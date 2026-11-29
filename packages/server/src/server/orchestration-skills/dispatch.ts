import {
  AgentSkillsGetStatusRequestSchema,
  AgentSkillsGetStatusResponseSchema,
  AgentSkillsImportLegacySelectionRequestSchema,
  AgentSkillsImportLegacySelectionResponseSchema,
  AgentSkillsReconcileRequestSchema,
  AgentSkillsReconcileResponseSchema,
  AgentSkillsSaveSelectionRequestSchema,
  AgentSkillsSaveSelectionResponseSchema,
  AgentSkillsUninstallRequestSchema,
  AgentSkillsUninstallResponseSchema,
  type SessionInboundMessage,
} from "@getpaseo/protocol/messages";
import { z } from "zod";
import type { OrchestrationSkills } from "./index.js";

export const OrchestrationSkillsRequestSchema = z.discriminatedUnion("type", [
  AgentSkillsGetStatusRequestSchema,
  AgentSkillsReconcileRequestSchema,
  AgentSkillsUninstallRequestSchema,
  AgentSkillsSaveSelectionRequestSchema,
  AgentSkillsImportLegacySelectionRequestSchema,
]);

export const OrchestrationSkillsResultSchema = z.discriminatedUnion("type", [
  AgentSkillsGetStatusResponseSchema,
  AgentSkillsReconcileResponseSchema,
  AgentSkillsUninstallResponseSchema,
  AgentSkillsSaveSelectionResponseSchema,
  AgentSkillsImportLegacySelectionResponseSchema,
]);

export type OrchestrationSkillsRequest = z.infer<typeof OrchestrationSkillsRequestSchema>;
export type OrchestrationSkillsResult = z.infer<typeof OrchestrationSkillsResultSchema>;

export function dispatchOrchestrationSkillsRequest(
  skills: OrchestrationSkills,
  request: OrchestrationSkillsRequest,
): Promise<OrchestrationSkillsResult>;
export function dispatchOrchestrationSkillsRequest(
  skills: OrchestrationSkills,
  request: SessionInboundMessage,
): Promise<OrchestrationSkillsResult> | undefined;
export function dispatchOrchestrationSkillsRequest(
  skills: OrchestrationSkills,
  request: SessionInboundMessage,
): Promise<OrchestrationSkillsResult> | undefined {
  switch (request.type) {
    case "agent.skills.get_status.request":
      return skills.getStatus().then<OrchestrationSkillsResult>((status) => ({
        type: "agent.skills.get_status.response",
        payload: { requestId: request.requestId, ...status },
      }));
    case "agent.skills.reconcile.request":
      return skills.reconcile().then<OrchestrationSkillsResult>((status) => ({
        type: "agent.skills.reconcile.response",
        payload: { requestId: request.requestId, ...status },
      }));
    case "agent.skills.uninstall.request":
      return skills.uninstall().then<OrchestrationSkillsResult>((status) => ({
        type: "agent.skills.uninstall.response",
        payload: { requestId: request.requestId, ...status },
      }));
    case "agent.skills.save_selection.request":
      return skills
        .saveSelection(request.selection, request.confirmedRemovals)
        .then<OrchestrationSkillsResult>((result) => ({
          type: "agent.skills.save_selection.response",
          payload: { requestId: request.requestId, ...result },
        }));
    case "agent.skills.import_legacy_selection.request":
      return skills
        .importLegacySelectionIfUnset(request.selection)
        .then<OrchestrationSkillsResult>((result) => ({
          type: "agent.skills.import_legacy_selection.response",
          payload: { requestId: request.requestId, ...result },
        }));
    default:
      return undefined;
  }
}
