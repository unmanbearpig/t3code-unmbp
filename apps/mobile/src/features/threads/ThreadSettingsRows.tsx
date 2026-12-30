import {
  modelReasoningLevels,
  type ReasoningLevelColumn,
} from "@t3tools/client-runtime/model-traits";
import { useGT } from "gt-react-native";
import { Pressable, View } from "react-native";
import { ProviderIcon } from "../../components/ProviderIcon";
import { AppText as Text } from "../../components/ui/AppText";
import { SymbolView } from "../../components/ui/AppSymbol";
import { cn } from "../../lib/cn";
import type { ModelOption } from "../../lib/modelOptions";

/** A row's margins, padding, provider logo and favorite button: what the name and level cells do not get. */
export const MODEL_ROW_FIXED_WIDTH = 16 + 10 + 24 + 40;

export function ModelRow(props: {
  readonly option: ModelOption;
  readonly selected: boolean;
  readonly onPress: () => void;
  readonly isFavorite: boolean;
  readonly favoritesLoaded: boolean;
  readonly onToggleFavorite: () => void;
  readonly showProvider: boolean;
  readonly columns: ReadonlyArray<ReasoningLevelColumn>;
  readonly cellWidth: number;
  readonly selectedLevel: string | boolean | undefined;
  readonly onPressLevel: (level: string) => void;
}) {
  const gt = useGT();
  const { option } = props;
  const badge = option.providerBadge;
  const disabled = option.isUnavailable === true || (option.isHidden === true && !props.selected);
  const levels = modelReasoningLevels(option.capabilities)?.levels;
  const status = [
    option.isLegacy ? gt({ context: "badge on an older model" })`Legacy` : null,
    option.isHidden ? gt({ context: "model is hidden from the picker" })`Hidden` : null,
    option.isUnavailable ? gt({ context: "model cannot be used" })`Unavailable` : null,
  ];
  const subtitle = [
    props.showProvider && badge?.showBadge ? badge.displayName : null,
    option.subtitle,
    ...status,
  ]
    .filter(Boolean)
    .join(" · ");
  return (
    <View
      className={cn(
        "mx-[8px] mb-[2px] flex-row items-center rounded-xl pl-[10px]",
        props.selected && "bg-grouped-card",
      )}
    >
      <Pressable
        accessibilityLabel={[
          option.label,
          props.showProvider ? option.providerLabel : null,
          option.subtitle,
          option.isDefault ? gt({ context: "badge on the default model" })`Default` : null,
          ...status,
          option.notice,
        ]
          .filter(Boolean)
          .join(", ")}
        accessibilityRole="radio"
        accessibilityState={{ checked: props.selected, disabled }}
        className="min-h-[48px] min-w-0 flex-1 flex-row items-center gap-[8px] py-1.5 pr-1 active:opacity-70"
        disabled={disabled}
        onPress={props.onPress}
      >
        {props.showProvider ? (
          <ProviderIcon
            provider={option.providerDriver}
            iconUrl={option.providerIconUrl}
            size={16}
          />
        ) : null}
        <View className="min-w-0 flex-1">
          <Text
            className={cn(
              "text-[15px] text-foreground",
              props.selected ? "font-t3-semibold" : "font-t3-medium",
            )}
            numberOfLines={2}
          >
            {option.shortName ?? option.label}
          </Text>
          {subtitle ? (
            <Text className="text-xs text-foreground-muted" numberOfLines={2}>
              {subtitle}
            </Text>
          ) : null}
          {option.notice ? (
            <Text className="text-xs text-foreground-muted">{option.notice}</Text>
          ) : null}
        </View>
      </Pressable>
      {levels
        ? props.columns.map((column) => {
            const level = levels.find(({ id }) => id === column.id);
            if (!level) return <View key={column.id} style={{ width: props.cellWidth }} />;
            const checked = props.selectedLevel === level.id;
            return (
              <Pressable
                key={column.id}
                accessibilityLabel={`${option.label}, ${level.label}`}
                accessibilityRole="radio"
                accessibilityState={{ checked, disabled }}
                className="h-[48px] items-center justify-center active:opacity-60"
                disabled={disabled}
                onPress={() => props.onPressLevel(level.id)}
                style={{ width: props.cellWidth }}
              >
                <View
                  className={cn(
                    "h-[32px] w-[28px] items-center justify-center rounded-lg",
                    checked && "bg-primary",
                  )}
                >
                  <Text
                    className={cn(
                      "text-[15px]",
                      checked
                        ? "font-t3-semibold text-primary-foreground"
                        : "font-t3-medium text-foreground-muted",
                    )}
                    numberOfLines={1}
                  >
                    {column.symbol}
                  </Text>
                </View>
              </Pressable>
            );
          })
        : null}
      <Pressable
        accessibilityLabel={
          props.isFavorite
            ? gt`Remove from favorites: ${{ provider: option.providerLabel }}, ${{ model: option.label }}`
            : gt`Add to favorites: ${{ provider: option.providerLabel }}, ${{ model: option.label }}`
        }
        accessibilityRole="button"
        accessibilityState={{ disabled: !props.favoritesLoaded, selected: props.isFavorite }}
        className="min-h-[48px] w-[40px] items-center justify-center"
        disabled={!props.favoritesLoaded}
        onPress={props.onToggleFavorite}
      >
        <SymbolView
          name={props.isFavorite ? "star.fill" : "star"}
          size={18}
          tintColorClassName={props.isFavorite ? "accent-icon" : "accent-icon-subtle"}
          type="monochrome"
        />
      </Pressable>
    </View>
  );
}
