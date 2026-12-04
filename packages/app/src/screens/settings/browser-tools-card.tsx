import { useTranslation } from "react-i18next";
import { HostConfigSwitch } from "./host-setting";

export function BrowserToolsRow({ serverId }: { serverId: string }) {
  const { t } = useTranslation();
  return (
    <HostConfigSwitch
      serverId={serverId}
      setting="browserToolsSetting"
      label={t("settings.host.hostSettings.browserTools")}
      hint={t("settings.host.hostSettings.browserHint")}
      workerHint={t("settings.host.hostSettings.workerBrowserHint")}
      read={(config) => config.browserTools.enabled}
      patch={(enabled) => ({ browserTools: { enabled } })}
      testID="host-page-browser-tools"
      accessibilityLabel={t("settings.host.hostSettings.enableBrowserTools")}
    />
  );
}
