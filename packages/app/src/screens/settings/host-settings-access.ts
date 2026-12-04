import { useTranslation } from "react-i18next";
import { useHostRuntimeIsConnected, useHostRuntimeSnapshot } from "@/runtime/host-runtime";

export type HostSetting =
  | "paseoToolsSetting"
  | "browserToolsSetting"
  | "appendSystemPromptSetting"
  | "workerTerminalProfiles"
  | "workerTerminalHooks"
  | "autoArchiveAfterMergeSetting"
  | "metadataGenerationSetting"
  | "metadataGenerationInstructions"
  | "workerBrowserHosting"
  | "workerOrchestration"
  | "skillManagement";

export function useHostSettingsAccess(serverId: string, setting: HostSetting) {
  const { t } = useTranslation();
  const connected = useHostRuntimeIsConnected(serverId);
  const snapshot = useHostRuntimeSnapshot(serverId);
  const info = snapshot?.client?.getLastServerInfoMessage();
  const features: Partial<Record<HostSetting | "browserHosting", boolean>> | undefined =
    info?.features;
  const isWorker = features?.workerOrchestration === true || features?.workerBrowserHosting === true;
  // The base server omits desktopManaged on logical hosts, including record-only hosts.
  const scoped =
    isWorker || (features?.browserHosting === false && info?.desktopManaged === undefined);
  const advertised = features?.[setting];
  const legacySetting =
    setting.endsWith("Setting") ||
    setting === "workerTerminalProfiles" ||
    setting === "workerTerminalHooks";
  // COMPAT(hostSettings): retain established config RPCs for stock standalone hosts,
  // including 0.18.2, until the supported standalone floor advertises these fields.
  const supported =
    advertised ??
    (!scoped &&
      legacySetting &&
      (setting !== "browserToolsSetting" || features?.browserHosting !== false));
  const canRead = info?.permissions?.includes("daemon.read") ?? !scoped;
  const canManage = info?.permissions?.includes("daemon.manage") ?? !scoped;
  const unavailable = !connected || !info
    ? t("workspace.terminal.hostDisconnected")
    : !supported
      ? t("settings.host.hostSettings.unsupported")
      : !canRead || !canManage
        ? t("settings.host.hostSettings.manageRequired")
        : undefined;
  return {
    isWorker,
    connected,
    supported: Boolean(info && supported),
    canRead: Boolean(connected && info && supported && canRead),
    unavailable,
  };
}
