/**
 * Dropdown Menu component
 *
 * Popover-based dropdown with keyboard navigation for menu items.
 */
import { bindPopoverController, handleMenuListKeydown, register } from "./registry.js";

const init = (el) => {
  let activeItem = null;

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

  const controller = bindPopoverController(el, {
    handleEscape: false,
    onOpen: () => {
      const items = getItems();
      if (items.length > 0) setActive(items[0]);
    },
    onClose: clearActive,
  });
  if (!controller) return;

  const { doc, trigger, popover, isOpen, close, cleanup: cleanupPopover } = controller;

  const getItems = () =>
    Array.from(
      popover.querySelectorAll(
        '[role="menuitem"]:not([aria-hidden="true"]):not([aria-disabled="true"]):not([disabled]),' +
        '[role="menuitemcheckbox"]:not([aria-hidden="true"]):not([aria-disabled="true"]):not([disabled]),' +
        '[role="menuitemradio"]:not([aria-hidden="true"]):not([aria-disabled="true"]):not([disabled])',
      ),
    );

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
    cleanupPopover();
    doc.removeEventListener("keydown", onKeydown);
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
