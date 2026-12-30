import { Toolbar } from "@base-ui/react/toolbar";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { memo, type Dispatch, type SetStateAction, useState } from "react";
import { msg, T, useMessages } from "gt-react";
import { PlusIcon, StarIcon } from "lucide-react";
import { ProviderInstanceIcon } from "./ProviderInstanceIcon";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";
import { cn } from "~/lib/utils";
import type { MessageResolver } from "../../i18n/messages";
import {
  isProviderInstancePickerReady,
  shouldShowInstanceBadge,
  type ProviderInstanceEntry,
} from "../../providerInstances";

function describeUnavailableInstance(
  entry: ProviderInstanceEntry,
  resolve: MessageResolver,
): string {
  const label = entry.displayName;
  // An unavailable instance (a driver this build lacks or the policy leaves out) says why instead.
  if ((!entry.enabled && entry.isAvailable) || entry.status === "disabled") {
    return resolve(msg`${{ label }}: Disabled in settings.`);
  }
  if (entry.status === "ready" && entry.isAvailable) {
    return label;
  }
  const message = entry.snapshot.message?.trim();
  if (message) {
    return resolve(
      entry.status === "error"
        ? msg`${{ label }}: Unavailable. ${{ message }}`
        : entry.status === "warning"
          ? msg`${{ label }}: Limited. ${{ message }}`
          : msg`${{ label }}: Not ready. ${{ message }}`,
    );
  }
  return resolve(
    entry.status === "error"
      ? msg`${{ label }}: Unavailable.`
      : entry.status === "warning"
        ? msg`${{ label }}: Limited.`
        : msg`${{ label }}: Not ready.`,
  );
}

const TAB_CLASS_NAME =
  "relative isolate flex size-9 cursor-pointer items-center justify-center rounded-md transition-colors hover:bg-foreground/10 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring aria-pressed:bg-foreground/10 forced-colors:aria-pressed:outline-2 forced-colors:aria-pressed:outline-solid";

const ModelPickerTab = memo(function ModelPickerTab(props: {
  entry: ProviderInstanceEntry;
  instanceEntries: ReadonlyArray<ProviderInstanceEntry>;
  badgeText: string | undefined;
  selected: boolean;
  hovered: boolean;
  disabledInstanceIds: ReadonlySet<ProviderInstanceId> | undefined;
  selectableUnavailableInstanceIds: ReadonlySet<ProviderInstanceId> | undefined;
  getDisabledInstanceTooltip: ((entry: ProviderInstanceEntry) => string) | undefined;
  messageResolver: MessageResolver;
  onSelectInstance: (instanceId: ProviderInstanceId | "favorites") => void;
  setHoveredInstanceId: Dispatch<SetStateAction<ProviderInstanceId | null>>;
}) {
  const isUnavailable = !isProviderInstancePickerReady(props.entry);
  const isContextDisabled = props.disabledInstanceIds?.has(props.entry.instanceId) ?? false;
  const unavailableSelectionIsReachable =
    props.selectableUnavailableInstanceIds?.has(props.entry.instanceId) ?? false;
  const isDisabled = (isUnavailable && !unavailableSelectionIsReachable) || isContextDisabled;
  const showInstanceBadge = shouldShowInstanceBadge(props.entry, props.instanceEntries);
  const tooltip = isUnavailable
    ? describeUnavailableInstance(props.entry, props.messageResolver)
    : isContextDisabled
      ? (props.getDisabledInstanceTooltip?.(props.entry) ?? props.entry.displayName)
      : props.entry.displayName;

  const button = (
    <Toolbar.Button
      className={cn(
        TAB_CLASS_NAME,
        isDisabled && "opacity-50 cursor-not-allowed hover:bg-transparent",
      )}
      data-provider-accent-color={props.entry.accentColor}
      onClick={() => !isDisabled && props.onSelectInstance(props.entry.instanceId)}
      onMouseEnter={() => props.setHoveredInstanceId(props.entry.instanceId)}
      onMouseLeave={() =>
        props.setHoveredInstanceId((current) =>
          current === props.entry.instanceId ? null : current,
        )
      }
      onFocus={() => props.setHoveredInstanceId(props.entry.instanceId)}
      onBlur={() =>
        props.setHoveredInstanceId((current) =>
          current === props.entry.instanceId ? null : current,
        )
      }
      disabled={isDisabled}
      focusableWhenDisabled={!isDisabled}
      aria-pressed={props.selected}
      type="button"
      aria-label={isUnavailable || isContextDisabled ? tooltip : props.entry.displayName}
    >
      <ProviderInstanceIcon
        driverKind={props.entry.driverKind}
        displayName={props.entry.displayName}
        accentColor={props.entry.accentColor}
        acpRegistryAgentId={props.entry.acpRegistryAgentId}
        acpRegistryIconUrl={props.entry.acpRegistryIconUrl}
        showBadge={showInstanceBadge}
        badgeText={props.badgeText}
        className="size-6 z-30"
        iconClassName="size-5"
        indicatorBackground={
          (props.hovered && !isDisabled) || props.selected ? "var(--muted)" : "var(--popover)"
        }
      />
    </Toolbar.Button>
  );

  const trigger = isDisabled ? <span className="relative block">{button}</span> : button;

  return (
    <Tooltip>
      <TooltipTrigger render={trigger} />
      <TooltipPopup side="top">{tooltip}</TooltipPopup>
    </Tooltip>
  );
});

export const ModelPickerTabs = memo(function ModelPickerTabs(props: {
  selectedInstanceId: ProviderInstanceId | "favorites";
  onSelectInstance: (instanceId: ProviderInstanceId | "favorites") => void;
  onFocusSearch: () => void;
  instanceEntries: ReadonlyArray<ProviderInstanceEntry>;
  /** Resolved over the picker's full instance list, so the tabs match the rows and trigger. */
  badgeTextByInstanceId: ReadonlyMap<ProviderInstanceId, string>;
  disabledInstanceIds?: ReadonlySet<ProviderInstanceId>;
  selectableUnavailableInstanceIds?: ReadonlySet<ProviderInstanceId>;
  getDisabledInstanceTooltip?: (entry: ProviderInstanceEntry) => string;
  /** Adds an Add provider action after the providers. */
  onAddProvider?: () => void;
}) {
  const m = useMessages();
  const [hoveredInstanceId, setHoveredInstanceId] = useState<ProviderInstanceId | null>(null);

  return (
    <Toolbar.Root
      // Wraps, so no provider hides behind a sideways scroll a mouse wheel cannot reach.
      className="flex shrink-0 flex-wrap gap-0.5 border-b border-border/70 px-2 py-1.5"
      data-model-picker-tabs="true"
      aria-label={m(msg("Providers"))}
      onKeyDown={(event) => {
        if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
        if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
        event.preventDefault();
        props.onFocusSearch();
      }}
    >
      <Tooltip>
        <TooltipTrigger
          render={
            <Toolbar.Button
              className={TAB_CLASS_NAME}
              onClick={() => props.onSelectInstance("favorites")}
              type="button"
              aria-label={m(msg("Favorites"))}
              aria-pressed={props.selectedInstanceId === "favorites"}
            >
              <StarIcon className="size-4.5 shrink-0 fill-current" aria-hidden />
            </Toolbar.Button>
          }
        />
        <TooltipPopup side="top">
          <T>Favorites</T>
        </TooltipPopup>
      </Tooltip>
      {props.instanceEntries.map((entry) => (
        <ModelPickerTab
          key={entry.instanceId}
          entry={entry}
          instanceEntries={props.instanceEntries}
          badgeText={props.badgeTextByInstanceId.get(entry.instanceId)}
          selected={props.selectedInstanceId === entry.instanceId}
          hovered={hoveredInstanceId === entry.instanceId}
          disabledInstanceIds={props.disabledInstanceIds}
          selectableUnavailableInstanceIds={props.selectableUnavailableInstanceIds}
          getDisabledInstanceTooltip={props.getDisabledInstanceTooltip}
          messageResolver={m}
          onSelectInstance={props.onSelectInstance}
          setHoveredInstanceId={setHoveredInstanceId}
        />
      ))}
      {props.onAddProvider ? (
        <Tooltip>
          <TooltipTrigger
            render={
              <Toolbar.Button
                className={cn(
                  TAB_CLASS_NAME,
                  "text-muted-foreground hover:text-foreground focus-visible:text-foreground",
                )}
                onClick={props.onAddProvider}
                type="button"
                aria-label={m(msg("Add provider"))}
              >
                <PlusIcon className="size-4.5 shrink-0" aria-hidden />
              </Toolbar.Button>
            }
          />
          <TooltipPopup side="top">
            <T>Add provider</T>
          </TooltipPopup>
        </Tooltip>
      ) : null}
    </Toolbar.Root>
  );
});
