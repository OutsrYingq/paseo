import { useCallback, useMemo } from "react";
import { useMutation } from "@tanstack/react-query";
import { useTranslation } from "react-i18next";
import { SettingsRow } from "@/components/settings";
import { Switch } from "@/components/ui/switch";
import { useDaemonConfig } from "@/hooks/use-daemon-config";
import { useHostFeature } from "@/runtime/host-features";
import { useHostRuntimeIsConnected } from "@/runtime/host-runtime";

/** The host's "give agents Paseo tools" row, bound to the host's config, for composing inside a SettingsCard. */
export function HostPaseoToolsRow({ serverId }: { serverId: string }) {
  const isConnected = useHostRuntimeIsConnected(serverId);
  const { config, patchConfig } = useDaemonConfig(serverId);
  const isWorker = useHostFeature(serverId, "workerOrchestration");

  const handleValueChange = useCallback(
    (next: boolean) => {
      void patchConfig({ mcp: { injectIntoAgents: next } });
    },
    [patchConfig],
  );

  if (!isConnected) return null;
  if (isWorker) return <WorkerToolsRows serverId={serverId} />;

  return (
    <PaseoToolsRow
      value={config?.mcp.injectIntoAgents !== false}
      onValueChange={handleValueChange}
    />
  );
}

const workerToolIds = ["create_agent", "get_agent_result"] as const;
const workerProviders = ["codex", "omp"] as const;

function WorkerToolsRows({ serverId }: { serverId: string }) {
  const { t } = useTranslation();
  const { config, patchConfig } = useDaemonConfig(serverId);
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
      const updated = await patchConfig({
        providers: {
          [provider]: { paseoTools: { enabled: true, disabledTools: [...disabledTools] } },
        },
      });
      if (!updated) throw new Error(t("workspace.terminal.hostDisconnected"));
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
  return (
    <>
      {workerProviders.flatMap((provider) => {
        const settings = config?.providers[provider];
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
              hint={t("settings.host.tools.workerHint")}
              error={
                mutation.isError &&
                mutation.variables?.provider === provider &&
                mutation.variables.tool === tool
                  ? t("settings.host.orchestration.enableTools.updateFailed")
                  : undefined
              }
            >
              <Switch
                value={policy?.enabled !== false && !policy?.disabledTools?.includes(tool)}
                onValueChange={onValueChange[`${provider}:${tool}`]}
                disabled={mutation.isPending || settings.enabled === false}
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
