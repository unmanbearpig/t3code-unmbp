import type { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  modelReasoningLevels,
  type ReasoningLevelColumn,
} from "@t3tools/client-runtime/model-traits";
import type { ModelCapabilities } from "@t3tools/contracts/model";
import { T, useGT } from "gt-react";
import { type KeyboardEvent, memo } from "react";
import { CheckIcon, StarIcon } from "lucide-react";
import { getDisplayModelName } from "./providerIconUtils";
import { ComboboxItem } from "../ui/combobox";
import { Button } from "../ui/button";
import { Badge } from "../ui/badge";
import { Kbd } from "../ui/kbd";
import { cn } from "~/lib/utils";
import { textDirection } from "~/textDirection";
import { modelPickerModelKey } from "./modelPickerKeys";
import { ProviderInstanceIcon } from "./ProviderInstanceIcon";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";

export const ModelListRow = memo(function ModelListRow(props: {
  index: number;
  slug: string;
  name: string;
  subProvider?: string | undefined;
  /** Off under a heading that already names the sub-provider. */
  showSubProvider: boolean;
  instanceId: ProviderInstanceId;
  driverKind: ProviderDriverKind;
  providerDisplayName: string;
  providerAccentColor?: string | undefined;
  acpRegistryAgentId?: string | undefined;
  acpRegistryIconUrl?: string | undefined;
  isFavorite: boolean;
  /** In Favorites every row is starred, so the star shows only on hover. */
  favoriteStarOnHover?: boolean;
  isSelected: boolean;
  /** Marks this instance apart from another of the same provider. */
  showInstanceBadge: boolean;
  providerBadgeText?: string | undefined;
  showNewBadge?: boolean;
  unavailable?: boolean;
  notice?: string | undefined;
  jumpLabel?: string | null;
  disabledReason?: string | null;
  onToggleFavorite: (instanceId: ProviderInstanceId, slug: string) => void;
  capabilities?: ModelCapabilities | null | undefined;
  /** The reasoning levels this list has cells for; none where the picker sets only a model. */
  levelColumns: ReadonlyArray<ReasoningLevelColumn>;
  /** The level the selected model runs at. */
  selectedLevel?: string | undefined;
  /** Why the prompt, not a cell, sets the level of a model that follows it. */
  promptLevelNote?: string | undefined;
  onPickLevel?: ((instanceId: ProviderInstanceId, slug: string, level: string) => void) | undefined;
  onLeaveLevels: () => void;
}) {
  const gt = useGT();
  const model = {
    slug: props.slug,
    name: props.name,
    subProvider: props.subProvider,
  };

  const row = (
    <ComboboxItem
      hideIndicator
      selectedFill={false}
      index={props.index}
      value={modelPickerModelKey(props.instanceId, props.slug)}
      disabled={Boolean(props.disabledReason)}
      data-model-row={modelPickerModelKey(props.instanceId, props.slug)}
      className={cn(
        "group relative w-full !min-w-0 max-w-full cursor-pointer",
        props.disabledReason &&
          "data-disabled:pointer-events-auto data-disabled:cursor-not-allowed",
      )}
    >
      {/* The logo names the provider; only a sub-provider needs a second line. */}
      <ProviderInstanceIcon
        driverKind={props.driverKind}
        displayName={props.providerDisplayName}
        accentColor={props.providerAccentColor}
        acpRegistryAgentId={props.acpRegistryAgentId}
        acpRegistryIconUrl={props.acpRegistryIconUrl}
        showBadge={props.showInstanceBadge}
        badgeText={props.providerBadgeText}
        className="h-4"
        size="compact"
        iconClassName="size-4"
        indicatorBackground="var(--popover)"
      />
      <div className="min-w-0 flex-1 text-left">
        <div className="flex min-w-0 items-center gap-2">
          <div
            className="line-clamp-2 min-w-0 text-sm font-normal leading-snug wrap-break-word"
            // Names the row in full on hover only when it is cut off.
            onPointerEnter={(event) => {
              const name = event.currentTarget;
              name.title = name.scrollHeight > name.clientHeight ? getDisplayModelName(model) : "";
            }}
          >
            {getDisplayModelName(model)}
            {/* The logo is decorative, so name the provider for screen readers. */}
            <span className="sr-only">
              , {props.providerDisplayName}
              {props.subProvider && !props.showSubProvider ? `, ${props.subProvider}` : null}
            </span>
          </div>
          {/* A filled level already marks the selected row. */}
          {props.isSelected && props.selectedLevel === undefined ? (
            <CheckIcon className="size-3.5 shrink-0" aria-hidden="true" />
          ) : null}
          {props.subProvider ? (
            <span className="min-w-0 shrink truncate text-xs text-muted-foreground/70">
              {props.subProvider}
            </span>
          ) : null}
          {props.showNewBadge ? (
            <span
              className="shrink-0 rounded border border-update/35 bg-update/15 px-0.5 py-px text-3xs font-bold uppercase leading-none tracking-wide text-update-foreground"
              aria-label={gt`New model`}
            >
              {gt({ context: "badge on a newly added model" })`New`}
            </span>
          ) : null}
          {props.unavailable ? (
            <Badge variant="outline" size="sm">
              <T context="badge on a model that cannot be selected">Unavailable</T>
            </Badge>
          ) : null}
        </div>
        {props.showSubProvider && props.subProvider ? (
          <div dir="auto" className="truncate text-xs leading-snug text-muted-foreground/70">
            {props.subProvider}
          </div>
        ) : null}
        {props.notice ? (
          <div
            className="mt-1 text-xs font-normal leading-snug text-muted-foreground wrap-break-word"
            dir={textDirection(props.notice)}
          >
            {props.notice}
          </div>
        ) : null}
      </div>

      {/* Before the cells, which line up from row to row. */}
      {props.jumpLabel ? <Kbd>{props.jumpLabel}</Kbd> : null}
      <div className="flex shrink-0 items-center gap-1">
        <LevelCells {...props} />
        <SharedTooltipTrigger
          render={
            <Button
              size="icon-xs"
              variant="ghost-muted"
              onClick={(event) => {
                event.stopPropagation();
                props.onToggleFavorite(props.instanceId, props.slug);
              }}
              onKeyDown={(event) => {
                if (event.key !== "Escape") event.stopPropagation();
              }}
              disabled={Boolean(props.disabledReason)}
              aria-label={props.isFavorite ? gt`Remove from favorites` : gt`Add to favorites`}
            >
              <StarIcon
                className={cn(
                  "size-3.5 sm:size-3",
                  props.isFavorite && "fill-current text-warning",
                  (!props.isFavorite || props.favoriteStarOnHover) &&
                    "opacity-0 group-hover:opacity-100 group-data-highlighted:opacity-100 in-focus-visible:opacity-100 pointer-coarse:opacity-100",
                )}
              />
            </Button>
          }
          label={props.isFavorite ? gt`Remove from favorites` : gt`Add to favorites`}
          align="center"
        />
      </div>
    </ComboboxItem>
  );

  if (!props.disabledReason) {
    return row;
  }

  return (
    <SharedTooltipTrigger
      render={row}
      label={props.disabledReason}
      side="left"
      align="center"
      disabled={false}
    />
  );
});

const LEVEL_CELL_WIDTH = "w-7";

/** One button per reasoning level, so a click picks the model at that level. */
function LevelCells(props: {
  name: string;
  slug: string;
  instanceId: ProviderInstanceId;
  capabilities?: ModelCapabilities | null | undefined;
  levelColumns: ReadonlyArray<ReasoningLevelColumn>;
  selectedLevel?: string | undefined;
  promptLevelNote?: string | undefined;
  unavailable?: boolean;
  disabledReason?: string | null;
  onPickLevel?: ((instanceId: ProviderInstanceId, slug: string, level: string) => void) | undefined;
  onLeaveLevels: () => void;
}) {
  const { onPickLevel } = props;
  const reasoning = onPickLevel ? modelReasoningLevels(props.capabilities) : null;
  if (!reasoning || !onPickLevel) return null;
  const note = reasoning.isPromptControllable ? props.promptLevelNote : undefined;
  return (
    <div className="flex" onKeyDown={(event) => moveBetweenLevels(event, props.onLeaveLevels)}>
      {props.levelColumns.map((column) => {
        const level = reasoning.levels.find(({ id }) => id === column.id);
        if (!level) return <span key={column.id} className={LEVEL_CELL_WIDTH} />;
        const selected = props.selectedLevel === level.id;
        return (
          <SharedTooltipTrigger
            key={column.id}
            render={
              <button
                type="button"
                data-reasoning-level={level.id}
                data-default-level={level.isDefault || undefined}
                aria-label={`${props.name}, ${level.label}`}
                aria-pressed={selected}
                // Right from the search box reaches a row's levels, so they add no tab stops.
                tabIndex={-1}
                disabled={
                  Boolean(props.disabledReason) || props.unavailable === true || note !== undefined
                }
                className={cn(
                  LEVEL_CELL_WIDTH,
                  "flex h-6 cursor-pointer items-center justify-center rounded-md font-medium text-muted-foreground text-xs outline-none hover:bg-foreground/10 hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset disabled:cursor-not-allowed disabled:opacity-50 aria-pressed:bg-primary aria-pressed:text-primary-foreground forced-colors:aria-pressed:outline-2 forced-colors:aria-pressed:outline-solid",
                )}
                onClick={(event) => {
                  event.stopPropagation();
                  onPickLevel(props.instanceId, props.slug, level.id);
                }}
              />
            }
            label={note ?? level.label}
          >
            {column.symbol}
          </SharedTooltipTrigger>
        );
      })}
    </div>
  );
}

/** Left and Right walk one row's levels; Up, Down and typing go back to the search box. */
function moveBetweenLevels(event: KeyboardEvent<HTMLElement>, onLeave: () => void) {
  if (event.key === "Escape" || event.key === "Tab") return;
  // The row would take these as its own keys.
  event.stopPropagation();
  if (event.altKey || event.ctrlKey || event.metaKey) return;
  if (event.key === "Enter" || event.key === " ") return;
  const cells = Array.from(
    event.currentTarget.querySelectorAll<HTMLButtonElement>("button:not(:disabled)"),
  );
  const index = cells.findIndex((cell) => cell === event.target);
  const next =
    event.key === "ArrowRight"
      ? (cells[index + 1] ?? cells[index])
      : event.key === "ArrowLeft"
        ? cells[index - 1]
        : undefined;
  if (event.key.startsWith("Arrow")) event.preventDefault();
  if (next) next.focus();
  // A printable key lands in the box: focus moves before the browser inserts it.
  else if (event.key.startsWith("Arrow") || event.key.length === 1) onLeave();
}
