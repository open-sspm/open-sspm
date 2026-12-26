/**
 * Open-SSPM Component Registry
 *
 * Auto-initializes UI components when they appear in the DOM.
 * Replaces the Basecoat JS runtime with our own lightweight system.
 */

const components = new Map();
const componentState = new WeakMap();
const initializedElements = new Set();
let combinedSelector = "";
let observer = null;

const rebuildCombinedSelector = () => {
  const selectors = [];
  for (const { selector } of components.values()) {
    if (selector) selectors.push(selector);
  }
  combinedSelector = selectors.join(", ");
};

const initializedAttr = (name) => `data-${name}-initialized`;

// History snapshots copy DOM markers without copying live event listeners.
const isInitialized = (el, name) =>
  componentState.get(el)?.initialized.has(name) === true;

const getComponentState = (el) => {
  let state = componentState.get(el);
  if (!state) {
    state = { initialized: new Set(), cleanups: new Map() };
    componentState.set(el, state);
  }
  return state;
};

const markInitialized = (el, name) => {
  getComponentState(el).initialized.add(name);
  initializedElements.add(el);
  el.setAttribute(initializedAttr(name), "true");
};

const dispatchInitialized = (el, name) => {
  el.dispatchEvent(
    new CustomEvent("osspm:initialized", {
      bubbles: true,
      detail: { component: name },
    }),
  );
};

const isElementNode = (node) => node?.nodeType === 1;

const runCleanup = (el) => {
  const state = componentState.get(el);
  if (!state) return;

  for (const [name, cleanup] of state.cleanups) {
    try {
      cleanup();
    } catch (err) {
      console.error(`[osspm] Failed to cleanup "${name}":`, err);
    }
  }

  state.cleanups.clear();
  state.initialized.forEach((name) => {
    el.removeAttribute(initializedAttr(name));
  });
  state.initialized.clear();
  initializedElements.delete(el);
};

const cleanupTree = (root) => {
  if (!isElementNode(root)) return;
  for (const el of Array.from(initializedElements)) {
    if (el === root || root.contains(el)) {
      runCleanup(el);
    }
  }
};

const initializeElement = (name, { init }, el) => {
  if (isInitialized(el, name)) return;
  try {
    const cleanup = init(el);
    if (typeof cleanup === "function") {
      getComponentState(el).cleanups.set(name, cleanup);
    }
    markInitialized(el, name);
    dispatchInitialized(el, name);
  } catch (err) {
    console.error(`[osspm] Failed to init "${name}":`, err);
  }
};

const initMatchingElement = (el) => {
  for (const [name, def] of components) {
    if (el.matches(def.selector)) {
      initializeElement(name, def, el);
    }
  }
};

const initAll = (root = document.body) => {
  if (!combinedSelector || !root) return;
  try {
    root.querySelectorAll(combinedSelector).forEach(initMatchingElement);
  } catch {
    for (const [name, def] of components) {
      try {
        root.querySelectorAll(def.selector).forEach((el) => initializeElement(name, def, el));
      } catch (err) {
        console.error(`[osspm] Invalid selector for "${name}":`, err);
      }
    }
  }
};

const startObserver = () => {
  if (observer) return;
  observer = new MutationObserver((mutations) => {
    let sawRemovedElement = false;
    for (const mutation of mutations) {
      for (const node of mutation.removedNodes) {
        if (isElementNode(node)) {
          sawRemovedElement = true;
          break;
        }
      }

      for (const node of mutation.addedNodes) {
        if (node instanceof HTMLElement) {
          initMatchingElement(node);
          initAll(node);
        }
      }
    }

    if (sawRemovedElement && initializedElements.size > 0) {
      for (const el of Array.from(initializedElements)) {
        if (!el.isConnected) {
          runCleanup(el);
        }
      }
    }
  });
  observer.observe(document.body, { childList: true, subtree: true });
};

export const register = (name, selector, init) => {
  components.set(name, { selector, init });
  rebuildCombinedSelector();
};

export const start = () => {
  initAll();
  startObserver();
};

export const getEventTargetView = (doc) => {
  const view = doc?.defaultView;
  return view &&
    typeof view.addEventListener === "function" &&
    typeof view.removeEventListener === "function"
    ? view
    : null;
};

export const handleMenuListKeydown = (
  e,
  { items, activeItem, setActive, activateOnSpace = false, onActivate = null },
) => {
  const currentIndex = activeItem ? items.indexOf(activeItem) : -1;

  switch (e.key) {
    case "ArrowDown": {
      e.preventDefault();
      const next = currentIndex < items.length - 1 ? currentIndex + 1 : 0;
      setActive(items[next]);
      return true;
    }
    case "ArrowUp": {
      e.preventDefault();
      const prev = currentIndex > 0 ? currentIndex - 1 : items.length - 1;
      setActive(items[prev]);
      return true;
    }
    case "Home": {
      e.preventDefault();
      setActive(items[0]);
      return true;
    }
    case "End": {
      e.preventDefault();
      setActive(items[items.length - 1]);
      return true;
    }
    case "Enter":
    case " ": {
      if (e.key === " " && !activateOnSpace) return false;
      e.preventDefault();
      if (activeItem) {
        const link = activeItem.querySelector("a") || activeItem;
        link.click();
      }
      onActivate?.();
      return true;
    }
    default:
      return false;
  }
};

export const bindPopoverController = (el, { onOpen, onClose, handleEscape = true } = {}) => {
  const doc = el.ownerDocument;
  const trigger = el.querySelector("[aria-controls], [aria-expanded]");
  const popover = el.querySelector("[data-popover]");
  if (!trigger || !popover) return null;

  const isOpen = () => popover.getAttribute("aria-hidden") !== "true";

  const open = () => {
    doc.dispatchEvent(
      new CustomEvent("osspm:popover", { detail: { source: el } }),
    );
    popover.setAttribute("aria-hidden", "false");
    trigger.setAttribute("aria-expanded", "true");
    onOpen?.();
  };

  const close = () => {
    onClose?.();
    popover.setAttribute("aria-hidden", "true");
    trigger.setAttribute("aria-expanded", "false");
  };

  const onTriggerClick = (e) => {
    e.preventDefault();
    if (isOpen()) close();
    else open();
  };
  trigger.addEventListener("click", onTriggerClick);

  const onKeydown = handleEscape
    ? (e) => {
        if (e.key !== "Escape" || !isOpen() || e.defaultPrevented) return;
        if (e.target instanceof Element && e.target.closest("dialog[open]") && !el.contains(e.target)) return;
        e.preventDefault();
        close();
        trigger.focus();
      }
    : null;
  if (onKeydown) doc.addEventListener("keydown", onKeydown);

  const onDocumentClick = (e) => {
    if (!isOpen()) return;
    if (el.contains(e.target)) return;
    close();
  };
  doc.addEventListener("click", onDocumentClick);

  const onPopover = (e) => {
    if (e.detail?.source !== el && isOpen()) close();
  };
  doc.addEventListener("osspm:popover", onPopover);

  const cleanup = () => {
    trigger.removeEventListener("click", onTriggerClick);
    if (onKeydown) doc.removeEventListener("keydown", onKeydown);
    doc.removeEventListener("click", onDocumentClick);
    doc.removeEventListener("osspm:popover", onPopover);
  };

  return { doc, trigger, popover, isOpen, open, close, cleanup };
};

export const stop = () => {
  if (observer) {
    observer.disconnect();
    observer = null;
  }
  cleanupTree(document.body);
};
