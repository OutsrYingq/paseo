import { useCallback, useMemo, useState } from "react";
import { Text, View } from "react-native";
import { useTranslation } from "react-i18next";
import { StyleSheet } from "react-native-unistyles";
import type { AgentProvider } from "@getpaseo/protocol/agent-types";
import { AdaptiveModalSheet, type SheetHeader } from "@/components/adaptive-modal-sheet";
import { CombinedModelSelector } from "@/components/combined-model-selector";
import {
  SettingsCard,
  SettingsDetailRow,
  SettingsRow,
  SettingsSection,
} from "@/components/settings";
import { Button } from "@/components/ui/button";
import { FormTextInput } from "@/components/ui/form-field";
import { SegmentedControl } from "@/components/ui/segmented-control";
import { useProvidersSnapshot } from "@/hooks/use-providers-snapshot";
import { buildSelectableProviderSelectorProviders } from "@/provider-selection/provider-selection";
import { useHostSetting, type SaveHostSetting } from "./host-setting";
import { settingsStyles } from "@/styles/settings";

const METADATA_GENERATION_DOCS_URL = "https://paseo.sh/docs/metadata-generation";
type SelectionMode = "automatic" | "preferred";

function MetadataInstructionsSheet({
  initialInstructions,
  patchConfig,
  onClose,
}: {
  initialInstructions: string;
  patchConfig: SaveHostSetting;
  onClose: () => void;
}) {
  const { t } = useTranslation();
  const [draft, setDraft] = useState(initialInstructions);
  const [isSaving, setIsSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const header = useMemo<SheetHeader>(
    () => ({
      title: t("settings.metadataGeneration.instructions"),
      subtitle: (
        <Text style={styles.sheetSubtitle}>
          {t("settings.metadataGeneration.instructionsHint")}
        </Text>
      ),
    }),
    [t],
  );

  const normalizedDraft = draft.trim();
  const canSave = normalizedDraft !== initialInstructions && !isSaving;

  const handleChangeText = useCallback((nextText: string) => {
    setDraft(nextText);
    setError(null);
  }, []);

  const handleClose = useCallback(() => {
    if (isSaving) return;
    onClose();
  }, [isSaving, onClose]);

  const handleSave = useCallback(async () => {
    setIsSaving(true);
    setError(null);
    try {
      await patchConfig(
        { metadataGeneration: { instructions: normalizedDraft } },
        (saved) => (saved.metadataGeneration.instructions ?? "") === normalizedDraft,
      );
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setIsSaving(false);
    }
  }, [normalizedDraft, onClose, patchConfig]);

  return (
    <AdaptiveModalSheet
      header={header}
      visible
      onClose={handleClose}
      testID="metadata-generation-instructions-sheet"
      desktopMaxWidth={560}
    >
      <FormTextInput
        initialValue={initialInstructions}
        onChangeText={handleChangeText}
        placeholder={t("settings.metadataGeneration.instructionsPlaceholder")}
        accessibilityLabel={t("settings.metadataGeneration.instructions")}
        multiline
        numberOfLines={4}
        textAlignVertical="top"
        autoFocus
        editable={!isSaving}
        invalid={error !== null}
        style={styles.instructionsInput}
        testID="metadata-generation-instructions-input"
      />
      {error ? (
        <Text
          accessibilityRole="alert"
          style={settingsStyles.rowError}
          testID="metadata-generation-instructions-error"
        >
          {error}
        </Text>
      ) : null}
      <View style={styles.sheetActions}>
        <Button variant="ghost" onPress={handleClose} disabled={isSaving}>
          {t("common.actions.cancel")}
        </Button>
        <Button
          variant="default"
          onPress={handleSave}
          disabled={!canSave}
          loading={isSaving}
          testID="metadata-generation-instructions-save"
        >
          {t("common.actions.save")}
        </Button>
      </View>
    </AdaptiveModalSheet>
  );
}

function MetadataInstructionsRow({
  savedInstructions,
  patchConfig,
}: {
  savedInstructions: string;
  patchConfig: SaveHostSetting;
}) {
  const { t } = useTranslation();
  const [isEditing, setIsEditing] = useState(false);
  const summary = savedInstructions ? savedInstructions.replace(/\s+/g, " ") : undefined;

  const handleOpen = useCallback(() => setIsEditing(true), []);
  const handleClose = useCallback(() => setIsEditing(false), []);

  return (
    <>
      <SettingsDetailRow
        label={t("settings.metadataGeneration.instructions")}
        hint={t("settings.metadataGeneration.instructionsHint")}
        summary={summary}
        onPress={handleOpen}
        testID="metadata-generation-instructions-row"
      />
      {isEditing ? (
        <MetadataInstructionsSheet
          initialInstructions={savedInstructions}
          patchConfig={patchConfig}
          onClose={handleClose}
        />
      ) : null}
    </>
  );
}

function MetadataModelSelectionRows({
  serverId,
  configuredProviders,
  patchConfig,
  blocked,
}: {
  serverId: string;
  configuredProviders: Array<{ provider: string; model?: string; thinkingOptionId?: string }>;
  patchConfig: SaveHostSetting;
  blocked: string | undefined;
}) {
  const { t } = useTranslation();
  const snapshot = useProvidersSnapshot(serverId);
  const configuredProvider = configuredProviders[0] ?? null;
  const providers = useMemo(
    () =>
      buildSelectableProviderSelectorProviders(snapshot.entries, {
        selectedProvider: configuredProvider?.provider ?? null,
      }),
    [configuredProvider?.provider, snapshot.entries],
  );
  const savedMode: SelectionMode = configuredProvider ? "preferred" : "automatic";
  const [choosingModel, setChoosingModel] = useState(false);
  const [isSaving, setIsSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const mode = choosingModel ? "preferred" : savedMode;

  const modeOptions = useMemo(
    () => [
      {
        value: "automatic" as const,
        label: t("settings.metadataGeneration.automatic"),
        disabled: isSaving || Boolean(blocked),
      },
      {
        value: "preferred" as const,
        label: t("settings.metadataGeneration.preferred"),
        disabled: isSaving || Boolean(blocked),
      },
    ],
    [blocked, isSaving, t],
  );

  const saveProviders = useCallback(
    async (providersPatch: typeof configuredProviders) => {
      setIsSaving(true);
      setError(null);
      try {
        await patchConfig({ metadataGeneration: { providers: providersPatch } }, (saved) => {
          const savedProviders = saved.metadataGeneration.providers;
          return (
            savedProviders.length === providersPatch.length &&
            providersPatch.every(
              (entry, index) =>
                savedProviders[index].provider === entry.provider &&
                savedProviders[index].model === entry.model &&
                savedProviders[index].thinkingOptionId === entry.thinkingOptionId,
            )
          );
        });
        setChoosingModel(false);
      } catch (failure) {
        setError(failure instanceof Error ? failure.message : String(failure));
      } finally {
        setIsSaving(false);
      }
    },
    [patchConfig],
  );

  const handleModeChange = useCallback(
    (next: SelectionMode) => {
      setChoosingModel(next === "preferred" && savedMode === "automatic");
      if (next === "automatic") {
        void saveProviders([]);
      }
    },
    [saveProviders, savedMode],
  );

  const handleModelSelect = useCallback(
    (provider: AgentProvider, model: string) => {
      void saveProviders([
        { provider, ...(model ? { model } : {}) },
        ...configuredProviders.slice(1),
      ]);
    },
    [configuredProviders, saveProviders],
  );

  const handleSelectorOpen = useCallback(() => {
    snapshot.refetchIfStale(configuredProvider?.provider);
  }, [configuredProvider?.provider, snapshot]);
  const handleRetryProvider = useCallback(
    (provider: AgentProvider) => snapshot.refresh([provider]),
    [snapshot],
  );

  return (
    <>
      <SettingsRow
        label={t("settings.metadataGeneration.selection")}
        hint={
          mode === "automatic"
            ? t("settings.metadataGeneration.automaticHint")
            : t("settings.metadataGeneration.preferredHint")
        }
        error={error ?? blocked}
      >
        <SegmentedControl
          options={modeOptions}
          value={mode}
          onValueChange={handleModeChange}
          testID="metadata-generation-mode"
        />
      </SettingsRow>
      {mode === "preferred" ? (
        <View style={settingsStyles.rowBorder}>
          <SettingsRow
            label={t("settings.metadataGeneration.model")}
            hint={t("settings.metadataGeneration.modelHint")}
          >
            <CombinedModelSelector
              providers={providers}
              selectedProvider={configuredProvider?.provider ?? ""}
              selectedModel={configuredProvider?.model ?? ""}
              onSelect={handleModelSelect}
              isLoading={snapshot.isLoading || snapshot.isFetching}
              onOpen={handleSelectorOpen}
              onRetryProvider={handleRetryProvider}
              isRetryingProvider={snapshot.isRefreshing}
              disabled={isSaving || Boolean(blocked)}
              serverId={serverId}
              desktopPlacement="bottom-start"
            />
          </SettingsRow>
        </View>
      ) : null}
    </>
  );
}

export function MetadataGenerationPage({ serverId }: { serverId: string }) {
  const { t } = useTranslation();
  const { config, blocked, save } = useHostSetting(serverId, "metadataGenerationSetting");
  // COMPAT(metadataGenerationInstructions): added in v0.18.0, remove gate after 2027-06-01.
  const instructions = useHostSetting(serverId, "metadataGenerationInstructions");
  const docsLink = useMemo(
    () => ({ href: METADATA_GENERATION_DOCS_URL, label: t("settings.metadataGeneration.docs") }),
    [t],
  );

  return (
    <SettingsSection
      title={t("settings.metadataGeneration.title")}
      info={t("settings.metadataGeneration.description")}
      link={docsLink}
      testID="metadata-generation-settings"
    >
      <SettingsCard>
        {config ? (
          <MetadataModelSelectionRows
            key={serverId}
            serverId={serverId}
            configuredProviders={config.metadataGeneration.providers}
            patchConfig={save}
            blocked={blocked}
          />
        ) : (
          <SettingsRow label={t("settings.metadataGeneration.selection")} hint={blocked} />
        )}
        {instructions.config && !instructions.blocked ? (
          <MetadataInstructionsRow
            key={`instructions:${serverId}`}
            savedInstructions={instructions.config.metadataGeneration.instructions ?? ""}
            patchConfig={instructions.save}
          />
        ) : (
          <SettingsRow
            label={t("settings.metadataGeneration.instructions")}
            hint={instructions.blocked}
          />
        )}
      </SettingsCard>
    </SettingsSection>
  );
}

const styles = StyleSheet.create((theme) => ({
  sheetSubtitle: {
    color: theme.colors.foregroundMuted,
    fontSize: theme.fontSize.sm,
  },
  instructionsInput: {
    minHeight: 112,
  },
  sheetActions: {
    flexDirection: "row",
    justifyContent: "flex-end",
    gap: theme.spacing[2],
  },
}));
