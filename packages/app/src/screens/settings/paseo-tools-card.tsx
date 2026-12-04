import { useCallback, useMemo } from "react";
import { useMutation } from "@tanstack/react-query";
import { useTranslation } from "react-i18next";
import { SettingsRow } from "@/components/settings";
import { Switch } from "@/components/ui/switch";
import { HostConfigSwitch, useHostSetting } from "./host-setting";

/** The host's "give agents Paseo tools" row, bound to the host's config, for composing inside a SettingsCard. */
export function HostPaseoToolsRow({ serverId }: { serverId: string }) {
  const { t } = useTranslation();
  return (
    <HostConfigSwitch
      serverId={serverId}
      setting="paseoToolsSetting"
      label={t("settings.host.orchestration.enableTools.title")}
      hint={t("settings.host.orchestration.enableTools.hint")}
      workerHint={t("settings.host.hostSettings.workerPaseoHint")}
      read={(config) => config.mcp.injectIntoAgents}
      patch={(enabled) => ({ mcp: { injectIntoAgents: enabled } })}
      accessibilityLabel={t("settings.host.orchestration.enableTools.accessibilityLabel")}
      testID="host-page-paseo-tools"
    />
  );
}

const workerToolIds = ["create_agent", "get_agent_result"] as const;
const workerProviders = ["codex", "omp"] as const;

export function WorkerToolsRows({ serverId }: { serverId: string }) {
  const { t } = useTranslation();
  const { config, blocked, supported, save } = useHostSetting(serverId, "workerOrchestration");
  const mutation = useMutation({
    mutationFn: async ({
      provider,
      tool,
      enabled,
    }: {
      provider: "codex" | "omp";
      tool: (typeof workerToolIds)[number];
      enabled: boolean;
    }) => {
      const policy = config?.providers[provider]?.paseoTools;
      const disabledTools = new Set(policy?.disabledTools);
      if (policy?.enabled === false) {
        for (const id of workerToolIds) disabledTools.add(id);
      }
      if (enabled) disabledTools.delete(tool);
      else disabledTools.add(tool);
      await save(
        { providers: { [provider]: { paseoTools: { enabled: true, disabledTools: [...disabledTools] } } } },
        (saved) => {
          const policy = saved.providers[provider]?.paseoTools;
          return policy?.enabled === true &&
            [...disabledTools].every((id) => policy.disabledTools?.includes(id)) &&
            (policy.disabledTools?.length ?? 0) === disabledTools.size;
        },
      );
    },
  });
  const { mutate } = mutation;
  const onValueChange = useMemo(
    () =>
      Object.fromEntries(
        workerProviders.flatMap((provider) =>
          workerToolIds.map((tool) => [
            `${provider}:${tool}`,
            (enabled: boolean) => mutate({ provider, tool, enabled }),
          ]),
        ),
      ),
    [mutate],
  );
  if (!supported) return null;
  if (!config) {
    return <SettingsRow label={t("settings.host.hostSettings.workerProviderPolicy")} hint={blocked} />;
  }
  return (
    <>
      {workerProviders.flatMap((provider) => {
        const settings = config.providers[provider];
        if (!settings) return [];
        const policy = settings.paseoTools;
        return workerToolIds.map((tool) => {
          const label = `${provider === "codex" ? "Codex" : "OMP"} · ${t(
            tool === "create_agent"
              ? "settings.host.tools.workerCreate"
              : "settings.host.tools.workerResult",
          )}`;
          return (
            <SettingsRow
              key={`${provider}:${tool}`}
              label={label}
              hint={blocked ?? t("settings.host.tools.workerHint")}
              error={
                mutation.isError &&
                mutation.variables?.provider === provider &&
                mutation.variables.tool === tool
                  ? mutation.error.message
                  : undefined
              }
            >
              <Switch
                value={policy?.enabled !== false && !policy?.disabledTools?.includes(tool)}
                onValueChange={onValueChange[`${provider}:${tool}`]}
                disabled={Boolean(blocked) || mutation.isPending || settings.enabled === false}
                accessibilityLabel={label}
              />
            </SettingsRow>
          );
        });
      })}
    </>
  );
}

/** The Paseo tools row on its own, for a caller that decides what the switch is bound to. */
export function PaseoToolsRow({
  value,
  onValueChange,
  disabled,
}: {
  value: boolean;
  onValueChange: (next: boolean) => void;
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  return (
    <SettingsRow
      label={t("settings.host.orchestration.enableTools.title")}
      hint={t("settings.host.orchestration.enableTools.hint")}
    >
      <Switch
        value={value}
        onValueChange={onValueChange}
        disabled={disabled}
        accessibilityLabel={t("settings.host.orchestration.enableTools.accessibilityLabel")}
      />
    </SettingsRow>
  );
}
