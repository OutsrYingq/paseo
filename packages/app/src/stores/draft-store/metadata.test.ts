import { beforeEach, describe, expect, it } from "vitest";
import { buildDraftStoreKey } from "@/stores/draft-keys";
import { getDraftDelivery, useDraftStore } from "./index";

const draftKey = "draft:metadata";

describe("a draft's plugin metadata", () => {
  beforeEach(() => {
    useDraftStore.setState({ drafts: {}, metadataByDraftKey: {} });
  });

  it("is there when the draft's composer mounts again", () => {
    const store = useDraftStore.getState();
    store.editDraftText({ draftKey, text: "review this" });
    store.patchDraftMetadata({ draftKey, patch: { "plugin.review": true, "plugin.tag": "a" } });
    store.patchDraftMetadata({ draftKey, patch: { "plugin.tag": null } });

    // A remount reads the store again; nothing from the unmounted composer is kept.
    const remounted = useDraftStore.getState();
    expect(remounted.getDraftInput(draftKey)?.text).toBe("review this");
    expect(remounted.metadataByDraftKey[draftKey]).toEqual({ "plugin.review": true });
  });

  it("is dropped with the prompt once the draft is sent, and not before", () => {
    const store = useDraftStore.getState();
    store.patchDraftMetadata({ draftKey, patch: { "plugin.review": true } });

    store.clearDraftInput({ draftKey, lifecycle: "abandoned" });
    expect(useDraftStore.getState().metadataByDraftKey[draftKey]).toEqual({
      "plugin.review": true,
    });

    store.clearDraftMetadata({ draftKey });
    expect(useDraftStore.getState().metadataByDraftKey[draftKey]).toBeUndefined();
  });
});

describe("a running agent's draft delivery", () => {
  it("keeps an uncertain send on remount but clears it on explicit edits and new sends", () => {
    const key = buildDraftStoreKey({ serverId: "host", agentId: "agent" });
    const otherHost = buildDraftStoreKey({ serverId: "other-host", agentId: "agent" });
    const otherAgent = buildDraftStoreKey({ serverId: "host", agentId: "other-agent" });
    const attachment = {
      kind: "workspace_file" as const,
      path: "a.ts",
      selection: { kind: "whole_file" as const },
    };
    const options = {
      messageId: "uncertain",
      activeTurnBehavior: "steer" as const,
      attachments: [],
    };
    const store = useDraftStore.getState();
    store.saveDraftInput({ draftKey: key, draft: { text: "review", attachments: [attachment] } });
    getDraftDelivery(key).remember(options, "review", [attachment]);

    expect(getDraftDelivery(otherHost).take("review", [attachment])).toBeUndefined();
    expect(getDraftDelivery(otherAgent).take("review", [attachment])).toBeUndefined();
    expect(getDraftDelivery(key).take("review", [{ ...attachment }])).toEqual(options);

    getDraftDelivery(key).remember(options, "review", [attachment]);
    store.replaceDraftText({ draftKey: key, text: "edited" });
    store.replaceDraftText({ draftKey: key, text: "review" });
    expect(getDraftDelivery(key).take("review", [attachment])).toBeUndefined();

    getDraftDelivery(key).remember(options, "review", [attachment]);
    store.clearDraftInput({ draftKey: key, lifecycle: "sent" });
    expect(getDraftDelivery(key).take("review", [attachment])).toBeUndefined();
  });
});
