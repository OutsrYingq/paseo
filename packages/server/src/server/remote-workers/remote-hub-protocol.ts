import {
  HubManagementDaemonConnectRequestSchema,
  HubManagementDaemonConnectResponseSchema,
  HubManagementDaemonDisconnectRequestSchema,
  HubManagementDaemonDisconnectResponseSchema,
  HubManagementDaemonGetStatusRequestSchema,
  HubManagementDaemonGetStatusResponseSchema,
  HubManagementDaemonPermissionsUpdateRequestSchema,
  HubManagementDaemonPermissionsUpdateResponseSchema,
  type SessionInboundMessage,
} from "@getpaseo/protocol/messages";
import { z } from "zod";

export const HUB_HEADER = "x-paseo-hub";
export const HUB_VERSION = "1";
export const HUB_MAX_TEXT_BYTES = 1024 * 1024;

const managementRequest = z.discriminatedUnion("type", [
  HubManagementDaemonConnectRequestSchema,
  HubManagementDaemonGetStatusRequestSchema,
  HubManagementDaemonDisconnectRequestSchema,
  HubManagementDaemonPermissionsUpdateRequestSchema,
]);
const managementResponse = z.discriminatedUnion("type", [
  HubManagementDaemonConnectResponseSchema,
  HubManagementDaemonGetStatusResponseSchema,
  HubManagementDaemonDisconnectResponseSchema,
  HubManagementDaemonPermissionsUpdateResponseSchema,
]);
export type RemoteHubManagementRequest = z.infer<typeof managementRequest>;
export type RemoteHubManagementResponse = z.infer<typeof managementResponse>;

const managementTypes: ReadonlySet<SessionInboundMessage["type"]> = new Set(
  managementRequest.options.map((schema) => schema.shape.type.value),
);
export function isHubManagementRequest(
  message: SessionInboundMessage,
): message is RemoteHubManagementRequest {
  return managementTypes.has(message.type);
}

const epoch = { epoch: z.uuid() };
const socket = { ...epoch, socketId: z.uuid() };
const principalId = z.string().min(1);
const permissions = z.array(z.literal("hub.execute")).max(1);
const text = z.string().max(HUB_MAX_TEXT_BYTES).refine((value) => Buffer.byteLength(value) <= HUB_MAX_TEXT_BYTES);

export const RemoteHubOperations = [
  z.strictObject({ kind: z.literal("hubStart"), ...epoch, hostname: z.string().min(1) }),
  z.strictObject({ kind: z.literal("hubStop"), ...epoch }),
  z.strictObject({ kind: z.literal("hubManage"), ...epoch, request: managementRequest }),
  z.strictObject({ kind: z.literal("hubSend"), ...socket, text }),
  z.strictObject({ kind: z.literal("hubClose"), ...socket }),
] as const;
export type RemoteHubOperation = z.infer<(typeof RemoteHubOperations)[number]>;
export const HUB_OPERATION_KINDS = new Set<string>(
  RemoteHubOperations.map((schema) => schema.shape.kind.value),
);

export const RemoteHubEvents = [
  z.strictObject({
    type: z.literal("hubOpened"),
    ...socket,
    principalId,
    daemonId: z.string().min(1),
    permissions,
    sessionProtocol: z.enum(["legacy", "session-v1"]),
  }),
  z.strictObject({ type: z.literal("hubMessage"), ...socket, text }),
  z.strictObject({ type: z.literal("hubClosed"), ...socket }),
  z.strictObject({ type: z.literal("hubPermissions"), ...epoch, principalId, permissions }),
] as const;
export type RemoteHubEvent = z.infer<(typeof RemoteHubEvents)[number]>;
export const HUB_EVENT_TYPES = new Set<string>(
  RemoteHubEvents.map((schema) => schema.shape.type.value),
);

export const remoteHubResults = {
  hubStart: z.null(),
  hubStop: z.null(),
  hubManage: managementResponse,
  hubSend: z.null(),
  hubClose: z.null(),
};
