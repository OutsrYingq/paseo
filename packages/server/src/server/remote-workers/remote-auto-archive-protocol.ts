import { z } from "zod";

const cwd = z.string().min(1);
const id = z.uuid();
const pullRequestUrl = z.string().min(1);

export const RemoteAutoArchiveOperationSchema = z.discriminatedUnion("kind", [
  z.strictObject({
    kind: z.literal("workspaceAutoArchiveObserve"),
    checkouts: z.array(z.strictObject({ cwd, id })),
  }),
  z.strictObject({ kind: z.literal("workspaceAutoArchiveConfirm"), cwd, pullRequestUrl }),
]);

export const remoteAutoArchiveResults = {
  workspaceAutoArchiveObserve: z.null(),
  workspaceAutoArchiveConfirm: z.boolean(),
};

export const RemoteAutoArchiveEventSchema = z.strictObject({
  type: z.literal("workspaceAutoArchiveSnapshot"),
  payload: z.strictObject({
    cwd,
    id,
    pullRequestUrl: pullRequestUrl.nullable(),
    state: z.enum(["open", "merged", "other"]),
  }),
});

export type RemoteAutoArchiveEvent = z.infer<typeof RemoteAutoArchiveEventSchema>;
export type RemoteAutoArchiveOperation = z.infer<typeof RemoteAutoArchiveOperationSchema>;
