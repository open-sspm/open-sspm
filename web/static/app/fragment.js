import {
  openServerDialogs,
  wireDialogCloseButtons,
  wireDialogCloseNavigation,
  wireDialogOpenTriggers,
  wireDialogRemoveOnClose,
} from "open-sspm-app/dialogs.js";
import { wireCopyButtons } from "open-sspm-app/copy.js";

const boundAutosubmit = new WeakSet();
const boundDiscoveryDispositions = new WeakSet();
const boundConnectorModes = new WeakSet();
const boundRowLinks = new WeakSet();

const INTERACTIVE_ROW_SELECTOR = [
  "a[href]",
  "button",
  "input",
  "select",
  "textarea",
  "label",
  "summary",
  "[role='button']",
  "[role='link']",
  "[contenteditable='true']",
].join(",");

const HX_LAZY_STATE_PENDING = "pending";
const HX_LAZY_STATE_LOADED = "loaded";
// Track lazy request state per live element instead of DOM data attributes so
// HTMX history snapshots taken while a request is in flight never restore a
// stale pending marker with no active request.
const lazyHxStates = new WeakMap();

const getLazyHxState = (element) => {
  if (!(element instanceof HTMLElement)) return "";
  return lazyHxStates.get(element) || "";
};

export const isManagedLazyHx = (element) => element instanceof HTMLElement && element.hasAttribute("data-hx-lazy-load");

export const isLazyHxPending = (element) => isManagedLazyHx(element) && getLazyHxState(element) === HX_LAZY_STATE_PENDING;

export const isLazyHxLoaded = (element) => isManagedLazyHx(element) && getLazyHxState(element) === HX_LAZY_STATE_LOADED;

export const markLazyHxPending = (element) => {
  if (!isManagedLazyHx(element)) return;
  lazyHxStates.set(element, HX_LAZY_STATE_PENDING);
};

export const markLazyHxLoaded = (element) => {
  if (!isManagedLazyHx(element)) return;
  lazyHxStates.set(element, HX_LAZY_STATE_LOADED);
};

export const clearLazyHxPending = (element) => {
  if (!isManagedLazyHx(element)) return;
  if (!isLazyHxPending(element)) return;
  lazyHxStates.delete(element);
};

export const hasLazyHxError = (element) => {
  if (!(element instanceof HTMLElement)) return false;
  if (element.hasAttribute("data-hx-lazy-error")) return true;
  return element.querySelector("[data-hx-lazy-error]") instanceof HTMLElement;
};

export const wireAutosubmit = (root = document) => {
  root.querySelectorAll("[data-autosubmit]").forEach((element) => {
    if (!(element instanceof HTMLElement)) return;
    if (boundAutosubmit.has(element)) return;
    element.addEventListener("change", () => {
      const form = element.closest("form");
      if (form instanceof HTMLFormElement) {
        if (typeof form.requestSubmit === "function") {
          form.requestSubmit();
        } else {
          form.submit();
        }
      }
    });
    boundAutosubmit.add(element);
  });
};

const syncDiscoveryReplacementFields = (select) => {
  if (!(select instanceof HTMLSelectElement)) return;
  const form = select.closest("form");
  if (!(form instanceof HTMLFormElement)) return;

  const replacementFields = form.querySelector("[data-discovery-replacement-fields]");
  if (!(replacementFields instanceof HTMLElement)) return;

  replacementFields.hidden = (select.value || "").trim() !== "replace";
};

export const wireDiscoveryGovernanceDisposition = (root = document) => {
  root.querySelectorAll("select[data-discovery-review-disposition]").forEach((element) => {
    if (!(element instanceof HTMLSelectElement)) return;
    if (boundDiscoveryDispositions.has(element)) {
      syncDiscoveryReplacementFields(element);
      return;
    }

    element.addEventListener("change", () => {
      syncDiscoveryReplacementFields(element);
      const followUp = element.form?.querySelector("[data-discovery-follow-up]");
      if (followUp instanceof HTMLDetailsElement && ["replace", "under_review"].includes(element.value)) {
        followUp.open = true;
      }
    });
    boundDiscoveryDispositions.add(element);
    syncDiscoveryReplacementFields(element);
  });
};

// Only submit the active mode. Switching back before saving must keep the draft.
const syncConnectorMode = (select) => {
  select.form?.querySelectorAll("[data-connector-modes]").forEach((group) => {
    const active = group.dataset.connectorModes.split(" ").includes(select.value);
    group.hidden = !active;
    if (group instanceof HTMLFieldSetElement) group.disabled = !active;
  });
};

const wireConnectorModes = (root) => {
  root.querySelectorAll("select[data-connector-mode]").forEach((select) => {
    if (!(select instanceof HTMLSelectElement)) return;
    if (!boundConnectorModes.has(select)) {
      select.addEventListener("change", () => syncConnectorMode(select));
      boundConnectorModes.add(select);
    }
    syncConnectorMode(select);
  });
};

const rowHref = (row) => (row.dataset.rowHref || "").trim();

const primaryRowAnchor = (row) => row.querySelector("a[href]");

const rowHasSelection = () => {
  if (typeof window.getSelection !== "function") return false;
  const selection = window.getSelection();
  if (!selection) return false;
  return selection.type === "Range" && selection.toString().trim() !== "";
};

const isInteractiveRowTarget = (target, row) => {
  if (!(target instanceof Element)) return false;
  const interactive = target.closest(INTERACTIVE_ROW_SELECTOR);
  if (!(interactive instanceof Element)) return false;
  if (!row.contains(interactive)) return false;
  return interactive !== row;
};

const rowNavigationHref = (row) => {
  const anchor = primaryRowAnchor(row);
  if (anchor instanceof HTMLAnchorElement) {
    return anchor.getAttribute("href") || anchor.href;
  }
  return rowHref(row);
};

const navigateToRowHref = (row, openInNewTab = false) => {
  const primaryAnchor = primaryRowAnchor(row);
  const href = rowNavigationHref(row);
  if (!href) return;

  if (openInNewTab) {
    window.open(href, "_blank", "noopener");
    return;
  }

  if (primaryAnchor instanceof HTMLAnchorElement) {
    primaryAnchor.click();
    return;
  }

  window.location.assign(href);
};

export const wireRowLinks = (root = document) => {
  root.querySelectorAll("tr[data-row-href]").forEach((row) => {
    if (!(row instanceof HTMLTableRowElement)) return;
    if (boundRowLinks.has(row)) return;
    if (!rowHref(row)) return;

    const hasPrimaryAnchor = primaryRowAnchor(row) instanceof HTMLAnchorElement;

    // The anchor remains the row's only keyboard and accessibility target.
    // Add synthetic link semantics only for the anchorless fallback case.
    if (!hasPrimaryAnchor) {
      if (!row.hasAttribute("tabindex")) {
        row.setAttribute("tabindex", "0");
      }
      if (!row.hasAttribute("role")) {
        row.setAttribute("role", "link");
      }
    }

    row.addEventListener("click", (event) => {
      if (event.button !== 0) return;
      if (event.defaultPrevented) return;
      if (rowHasSelection()) return;
      if (isInteractiveRowTarget(event.target, row)) return;
      navigateToRowHref(row, event.metaKey || event.ctrlKey || event.shiftKey);
    });

    row.addEventListener("auxclick", (event) => {
      if (event.button !== 1) return;
      if (event.defaultPrevented) return;
      if (rowHasSelection()) return;
      if (isInteractiveRowTarget(event.target, row)) return;
      navigateToRowHref(row, true);
    });

    if (!hasPrimaryAnchor) {
      row.addEventListener("keydown", (event) => {
        if (event.defaultPrevented) return;
        if (event.key !== "Enter" && event.key !== " ") return;
        if (isInteractiveRowTarget(event.target, row)) return;
        event.preventDefault();
        navigateToRowHref(row);
      });
    }

    boundRowLinks.add(row);
  });
};

export const initFragment = (root = document) => {
  wireConnectorModes(root);
  openServerDialogs(root);
  wireDialogOpenTriggers(root);
  wireDialogCloseNavigation(root);
  wireDialogCloseButtons(root);
  wireDialogRemoveOnClose(root);
  wireCopyButtons(root);
  wireAutosubmit(root);
  wireDiscoveryGovernanceDisposition(root);
  wireRowLinks(root);
};
