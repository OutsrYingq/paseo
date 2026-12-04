import { useCallback } from "react";
import { useMutation } from "@tanstack/react-query";
import { useTranslation } from "react-i18next";
import type { MutableDaemonConfig, MutableDaemonConfigPatch } from "@getpaseo/protocol/messages";
import { SettingsRow } from "@/components/settings";
import { Switch } from "@/components/ui/switch";
import { useDaemonConfig } from "@/hooks/use-daemon-config";
import { useHostSettingsAccess, type HostSetting } from "./host-settings-access";

export type SaveHostSetting = (
  patch: MutableDaemonConfigPatch,
  matches?: (saved: MutableDaemonConfig) => boolean,
) => Promise<MutableDaemonConfig>;

export function useHostSetting(serverId: string, setting: HostSetting) {
  const { t } = useTranslation();
  const access = useHostSettingsAccess(serverId, setting);
  const { config, isLoading, patchConfig } = useDaemonConfig(access.canRead ? serverId : null);
  const blocked = access.unavailable ?? (config
    ? undefined
    : t(isLoading ? "settings.host.hostSettings.loading" : "settings.host.hostSettings.loadFailed"));
  const save = useCallback<SaveHostSetting>(
    async (patch, matches) => {
      if (blocked) throw new Error(blocked);
      const saved = await patchConfig(patch);
      if (!saved) throw new Error(t("workspace.terminal.hostDisconnected"));
      if (matches && !matches(saved)) throw new Error(t("settings.host.hostSettings.notSaved"));
      return saved;
    },
    [blocked, patchConfig, t],
  );
  return { ...access, config, blocked, save };
}

export function HostConfigSwitch({
  serverId,
  setting,
  label,
  hint,
  workerHint,
  read,
  patch,
  testID,
  accessibilityLabel,
}: {
  serverId: string;
  setting: HostSetting;
  label: string;
  hint: string;
  workerHint?: string;
  read: (config: MutableDaemonConfig) => boolean;
  patch: (enabled: boolean) => MutableDaemonConfigPatch;
  testID?: string;
  accessibilityLabel?: string;
}) {
  const { t } = useTranslation();
  const { config, blocked, isWorker, save } = useHostSetting(serverId, setting);
  const mutation = useMutation({
    mutationFn: (enabled: boolean) => save(patch(enabled), (saved) => read(saved) === enabled),
  });
  const description = (isWorker && workerHint) || hint;
  const status = blocked ?? (mutation.isPending ? t("settings.host.hostSettings.saving") : undefined);
  return (
    <SettingsRow
      label={label}
      hint={status ? `${description}\n${status}` : description}
      error={mutation.error?.message}
      testID={testID ? `${testID}-card` : undefined}
    >
      <Switch
        value={config ? read(config) : null}
        disabled={Boolean(blocked) || mutation.isPending}
        onValueChange={mutation.mutate}
        accessibilityLabel={accessibilityLabel ?? label}
        testID={testID ? `${testID}-switch` : undefined}
      />
    </SettingsRow>
  );
}
