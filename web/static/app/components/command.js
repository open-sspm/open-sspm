/**
 * Command component
 *
 * Input-based filtering and keyboard navigation for command menus.
 */
import { register } from "./registry.js";

const init = (el) => {
  const input = el.querySelector("header input");
  if (!input) return;

  // The preserved input may now belong to a new menu or an empty response.
  input.removeAttribute("aria-activedescendant");
  input.removeAttribute("aria-controls");
  const menu = el.querySelector('[role="menu"]');
  if (!menu) return;

  const getItems = () =>
    Array.from(
      menu.querySelectorAll(
        '[role="menuitem"]:not([aria-hidden="true"]):not([aria-disabled="true"]):not([disabled])',
      ),
    );

  if (menu.id) input.setAttribute("aria-controls", menu.id);
  let activeItem = menu.querySelector("[data-command-active]");

  const clearActive = () => {
    if (activeItem) {
      activeItem.removeAttribute("data-command-active");
      input.removeAttribute("aria-activedescendant");
      activeItem = null;
    }
  };

  const setActive = (item) => {
    clearActive();
    if (!item) return;
    activeItem = item;
    // HTMX restores the class list for repeated result IDs after the swap.
    activeItem.setAttribute("data-command-active", "");
    if (item.id) input.setAttribute("aria-activedescendant", item.id);
    activeItem.scrollIntoView({ block: "nearest" });
  };

  const filterItems = () => {
    // HTMX preserves the input while results load. Disable links that still
    // point to the previous query, including the fallback search actions.
    if (menu.hasAttribute("data-command-query")) {
      const query = input.value.trim();
      menu.inert = query !== menu.dataset.commandQuery;
      menu.hidden = menu.inert && !query;
      setActive(menu.inert ? null : getItems()[0]);
      return;
    }

    const query = input.value.trim().toLowerCase();
    const items = menu.querySelectorAll("[data-filter]");

    items.forEach((item) => {
      const forced = item.hasAttribute("data-force");
      const filter = (item.dataset.filter || "").toLowerCase();
      const keywords = (item.dataset.keywords || "").toLowerCase();
      const match =
        forced ||
        !query ||
        filter.includes(query) ||
        keywords.includes(query);
      item.setAttribute("aria-hidden", String(!match));
    });

    clearActive();
    const visible = getItems();
    if (visible.length > 0) setActive(visible[0]);
  };

  const handleKeydown = (e) => {
    if (e.isComposing || menu.inert) return;
    const items = getItems();
    if (items.length === 0) return;

    const currentIndex = activeItem ? items.indexOf(activeItem) : -1;

    switch (e.key) {
      case "ArrowDown": {
        e.preventDefault();
        const next =
          currentIndex < items.length - 1 ? currentIndex + 1 : 0;
        setActive(items[next]);
        break;
      }
      case "ArrowUp": {
        e.preventDefault();
        const prev =
          currentIndex > 0 ? currentIndex - 1 : items.length - 1;
        setActive(items[prev]);
        break;
      }
      case "Home": {
        e.preventDefault();
        setActive(items[0]);
        break;
      }
      case "End": {
        e.preventDefault();
        setActive(items[items.length - 1]);
        break;
      }
      case "Enter": {
        e.preventDefault();
        if (activeItem) {
          const link = activeItem.querySelector("a") || activeItem;
          link.click();
        }
        break;
      }
    }
  };

  input.addEventListener("input", filterItems);
  input.addEventListener("keydown", handleKeydown);
  filterItems();

  return () => {
    input.removeEventListener("input", filterItems);
    input.removeEventListener("keydown", handleKeydown);
    if (el.contains(input)) {
      input.removeAttribute("aria-controls");
      clearActive();
    }
  };
};

register("command", ".command", init);
