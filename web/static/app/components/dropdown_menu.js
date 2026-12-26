/**
 * Dropdown Menu component
 *
 * Popover-based dropdown with keyboard navigation for menu items.
 */
import { handleMenuListKeydown, register } from "./registry.js";

const init = (el) => {
  const doc = el.ownerDocument;
  const trigger = el.querySelector("[aria-controls], [aria-expanded]");
  const popover = el.querySelector("[data-popover]");
  if (!trigger || !popover) return;

  const getItems = () =>
    Array.from(
      popover.querySelectorAll(
        '[role="menuitem"]:not([aria-hidden="true"]):not([aria-disabled="true"]):not([disabled]),' +
        '[role="menuitemcheckbox"]:not([aria-hidden="true"]):not([aria-disabled="true"]):not([disabled]),' +
        '[role="menuitemradio"]:not([aria-hidden="true"]):not([aria-disabled="true"]):not([disabled])',
      ),
    );

  let activeItem = null;

  const isOpen = () => popover.getAttribute("aria-hidden") !== "true";

  const clearActive = () => {
    if (activeItem) {
      activeItem.classList.remove("active");
      activeItem = null;
    }
  };

  const setActive = (item) => {
    clearActive();
    if (!item) return;
    activeItem = item;
    activeItem.classList.add("active");
    activeItem.scrollIntoView({ block: "nearest" });
  };

  const open = () => {
    doc.dispatchEvent(
      new CustomEvent("osspm:popover", { detail: { source: el } }),
    );
    popover.setAttribute("aria-hidden", "false");
    trigger.setAttribute("aria-expanded", "true");
    const items = getItems();
    if (items.length > 0) setActive(items[0]);
  };

  const close = () => {
    clearActive();
    popover.setAttribute("aria-hidden", "true");
    trigger.setAttribute("aria-expanded", "false");
  };

  const onTriggerClick = (e) => {
    e.preventDefault();
    if (isOpen()) close();
    else open();
  };
  trigger.addEventListener("click", onTriggerClick);

  // Return focus before an action opens a dialog. Otherwise the hidden menu
  // can consume the dialog's Escape key and leave focus on a hidden item.
  const onItemClick = (event) => {
    if (!(event.target instanceof Element)) return;
    const item = event.target.closest('[role="menuitem"]');
    if (!item || item.matches('[aria-disabled="true"], [disabled]')) return;
    trigger.focus({ preventScroll: true });
    close();
  };
  popover.addEventListener("click", onItemClick);

  const onKeydown = (e) => {
    if (!isOpen() || e.defaultPrevented) return;
    if (e.target instanceof Element && e.target.closest("dialog[open]") && !el.contains(e.target)) return;

    const items = getItems();
    if (items.length === 0) return;

    if (e.key === "Escape") {
      e.preventDefault();
      close();
      trigger.focus();
      return;
    }

    handleMenuListKeydown(e, {
      items,
      activeItem,
      setActive,
      activateOnSpace: true,
      onActivate: close,
    });
  };
  doc.addEventListener("keydown", onKeydown);

  const onDocumentClick = (e) => {
    if (!isOpen()) return;
    if (el.contains(e.target)) return;
    close();
  };
  doc.addEventListener("click", onDocumentClick);

  // Close when another popover opens
  const onPopover = (e) => {
    if (e.detail?.source !== el && isOpen()) close();
  };
  doc.addEventListener("osspm:popover", onPopover);

  // Mouse hover activates items
  const onMouseMove = (e) => {
    const item = e.target.closest(
      '[role="menuitem"], [role="menuitemcheckbox"], [role="menuitemradio"]',
    );
    if (item && !item.matches("[aria-disabled='true'], [disabled]")) {
      setActive(item);
    }
  };
  popover.addEventListener("mousemove", onMouseMove);

  const onMouseLeave = () => {
    clearActive();
  };
  popover.addEventListener("mouseleave", onMouseLeave);

  return () => {
    trigger.removeEventListener("click", onTriggerClick);
    doc.removeEventListener("keydown", onKeydown);
    doc.removeEventListener("click", onDocumentClick);
    doc.removeEventListener("osspm:popover", onPopover);
    popover.removeEventListener("click", onItemClick);
    popover.removeEventListener("mousemove", onMouseMove);
    popover.removeEventListener("mouseleave", onMouseLeave);
  };
};

register(
  "dropdown-menu",
  ".dropdown-menu",
  init,
);
