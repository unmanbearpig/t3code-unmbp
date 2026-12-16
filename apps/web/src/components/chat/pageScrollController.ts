const PAGE_SCROLL_ALIGNMENT_OFFSET_PX = 36;
const PAGE_SCROLL_BOUNDARY_EPSILON_PX = 1;

export type PageScrollKey = "PageUp" | "PageDown";
export type TimelineScrollKey = PageScrollKey | "Home" | "End";

export function isTimelineScrollKey(key: string): key is TimelineScrollKey {
  return key === "PageUp" || key === "PageDown" || key === "Home" || key === "End";
}

type PageScrollMetrics = {
  clientHeight: number;
  scrollHeight: number;
  scrollTop: number;
};

function canScrollInDirection(
  { clientHeight, scrollHeight, scrollTop }: PageScrollMetrics,
  key: TimelineScrollKey,
): boolean {
  const maxScrollTop = Math.max(0, scrollHeight - clientHeight);
  const clampedScrollTop = Math.min(maxScrollTop, Math.max(0, scrollTop));
  return key === "PageUp" || key === "Home"
    ? clampedScrollTop > PAGE_SCROLL_BOUNDARY_EPSILON_PX
    : clampedScrollTop < maxScrollTop - PAGE_SCROLL_BOUNDARY_EPSILON_PX;
}

export function getTimelinePageScrollKey({
  altKey,
  caretAtBoundary,
  clientHeight,
  ctrlKey,
  defaultPrevented,
  isComposing,
  key,
  keyCode,
  metaKey,
  scrollHeight,
  scrollTop,
  shiftKey,
}: {
  altKey: boolean;
  caretAtBoundary: boolean;
  clientHeight: number;
  ctrlKey: boolean;
  defaultPrevented: boolean;
  isComposing: boolean;
  key: string;
  keyCode: number;
  metaKey: boolean;
  scrollHeight: number;
  scrollTop: number;
  shiftKey: boolean;
}): TimelineScrollKey | null {
  if (!isTimelineScrollKey(key)) {
    return null;
  }
  if (
    defaultPrevented ||
    isComposing ||
    keyCode === 229 ||
    altKey ||
    ctrlKey ||
    metaKey ||
    shiftKey
  ) {
    return null;
  }

  if ((key === "Home" || key === "End") && !caretAtBoundary) return null;
  return canScrollInDirection({ clientHeight, scrollHeight, scrollTop }, key) ? null : key;
}

type PageScrollContainer = PageScrollMetrics & {
  getBoundingClientRect: () => {
    height: number;
  };
};

export function getPageScrollDistancePx({
  containerHeightPx,
  scrollPaddingBottomPx,
}: {
  containerHeightPx: number;
  scrollPaddingBottomPx: number;
}): number {
  return Math.max(0, containerHeightPx - PAGE_SCROLL_ALIGNMENT_OFFSET_PX - scrollPaddingBottomPx);
}

function getDirection(key: PageScrollKey): -1 | 1 {
  return key === "PageUp" ? -1 : 1;
}

export function createPageScrollController({
  getContainer,
  getScrollPaddingBottomPx,
  onScrollStart,
}: {
  getContainer: () => PageScrollContainer | null;
  getScrollPaddingBottomPx: () => number;
  onScrollStart?: (key: PageScrollKey) => void;
}) {
  let activeKey: PageScrollKey | null = null;
  const releaseActiveKey = () => {
    activeKey = null;
  };

  return {
    handleKeyDown(key: PageScrollKey) {
      const container = getContainer();
      if (!container || !canScrollInDirection(container, key)) return;

      if (activeKey !== key) {
        activeKey = key;
        onScrollStart?.(key);
      }

      const distance = getPageScrollDistancePx({
        containerHeightPx: container.getBoundingClientRect().height,
        scrollPaddingBottomPx: getScrollPaddingBottomPx(),
      });
      const maxScrollTop = Math.max(0, container.scrollHeight - container.clientHeight);
      // Each keydown, including native keyboard repeats, moves one page immediately.
      container.scrollTop = Math.min(
        maxScrollTop,
        Math.max(0, container.scrollTop + distance * getDirection(key)),
      );
    },
    handleKeyUp(key: string) {
      if (activeKey === key) releaseActiveKey();
    },
    releaseActiveKey,
    dispose: releaseActiveKey,
  };
}
const PAGE_SCROLL_ANIMATION_MS = 150;
type PageScrollEnv = {
  now: () => number;
  requestAnimationFrame: (callback: FrameRequestCallback) => number;
  cancelAnimationFrame: (handle: number) => void;
  setTimeout: (callback: () => void, delay: number) => number;
  clearTimeout: (handle: number) => void;
  prefersReducedMotion: () => boolean;
};

export function getPageScrollEnv(view: Window = window): PageScrollEnv {
  return {
    now: () => view.performance.now(),
    requestAnimationFrame: (callback) => view.requestAnimationFrame(callback),
    cancelAnimationFrame: (handle) => view.cancelAnimationFrame(handle),
    setTimeout: (callback, delay) => view.setTimeout(callback, delay),
    clearTimeout: (handle) => view.clearTimeout(handle),
    prefersReducedMotion: () => view.matchMedia("(prefers-reduced-motion: reduce)").matches,
  };
}

function easeInOut(progress: number): number {
  const ax = 3 * 0.42 - 3 * 0.58 + 1;
  const bx = 3 * (0.58 - 2 * 0.42);
  const cx = 3 * 0.42;
  const ay = -2;
  const by = 3;
  const x = (value: number) => ((ax * value + bx) * value + cx) * value;
  const y = (value: number) => (ay * value + by) * value * value;

  let value = progress;
  for (let index = 0; index < 5; index += 1) {
    const delta = x(value) - progress;
    const derivative = (3 * ax * value + 2 * bx) * value + cx;
    if (Math.abs(delta) < 1e-4 || derivative === 0) {
      break;
    }
    value -= delta / derivative;
    value = Math.min(1, Math.max(0, value));
  }

  return y(value);
}

export function animatePageScroll(
  apply: (progress: number) => void,
  signal: AbortSignal,
  env: PageScrollEnv,
): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  if (env.prefersReducedMotion()) {
    apply(1);
    return Promise.resolve();
  }

  return new Promise((resolve) => {
    const startTime = env.now();
    const step = (now: number) => {
      const progress = Math.min(1, Math.max(0, now - startTime) / PAGE_SCROLL_ANIMATION_MS);
      apply(easeInOut(progress));
      if (progress < 1 && !signal.aborted) {
        frame = env.requestAnimationFrame(step);
        return;
      }
      signal.removeEventListener("abort", cancel);
      resolve();
    };
    let frame = env.requestAnimationFrame(step);
    const cancel = () => {
      env.cancelAnimationFrame(frame);
      resolve();
    };
    signal.addEventListener("abort", cancel, { once: true });
  });
}
