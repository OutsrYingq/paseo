import { z } from "zod";

const agentId = z.string().min(1);
const requestId = z.uuid();
const bindingId = z.uuid();
const tool = z.string().regex(/^[a-z][a-z_]*$/);
const ToolDefinitionSchema = z.strictObject({
  name: tool,
  title: z.string().optional(),
  description: z.string(),
  inputSchema: z.record(z.string(), z.unknown()),
});
export type RemotePaseoToolDefinition = z.infer<typeof ToolDefinitionSchema>;
const PaseoToolsResultSchema = z.discriminatedUnion("ok", [
  z.strictObject({
    ok: z.literal(true),
    result: z.strictObject({
      content: z.array(z.looseObject({ type: z.string(), text: z.string().optional() })),
      structuredContent: z.unknown().optional(),
      isError: z.boolean().optional(),
    }),
  }),
  z.strictObject({ ok: z.literal(false), error: z.string() }),
]);
export type RemotePaseoToolsResult = z.infer<typeof PaseoToolsResultSchema>;

export const RemotePaseoToolsOperations = [
  z.strictObject({
    kind: z.literal("paseoToolsBind"),
    agentId,
    bindingId,
    provider: z.literal("codex"),
    tools: z.array(ToolDefinitionSchema),
  }),
  z.strictObject({ kind: z.literal("paseoToolsUnbind"), agentId, bindingId: bindingId.optional() }),
  z.strictObject({
    kind: z.literal("paseoToolsResult"), agentId, bindingId, requestId, result: PaseoToolsResultSchema,
  }),
] as const;
export type RemotePaseoToolsOperation = z.infer<(typeof RemotePaseoToolsOperations)[number]>;

export const RemotePaseoToolsEvents = [
  z.strictObject({
    type: z.literal("paseoToolsAction"),
    agentId,
    bindingId,
    requestId,
    tool,
    input: z.record(z.string(), z.unknown()),
  }),
] as const;
export type RemotePaseoToolsEvent = z.infer<(typeof RemotePaseoToolsEvents)[number]>;

export const remotePaseoToolsResults = {
  paseoToolsBind: z.strictObject({
    url: z.string().regex(/^http:\/\/127\.0\.0\.1:\d+\/mcp\/voice$/),
    token: z.string().regex(/^[A-Za-z0-9_-]{43}$/),
  }).nullable(),
  paseoToolsUnbind: z.null(),
  paseoToolsResult: z.null(),
};
export const PASEO_TOOLS_OPERATION_KINDS = new Set<string>(Object.keys(remotePaseoToolsResults));
