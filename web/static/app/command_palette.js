/**
 * Command Palette
 *
 * Opens a command dialog via ⌘K / Ctrl+K or trigger button click.
 */

const DIALOG_ID = "command-palette";
const TRIGGER_ATTR = "data-command-palette-trigger";
const DOCUMENT_BOUND_ATTR = "commandPaletteListenersBound";
const boundCommandDialogs = new WeakSet();

const getDialog = () => document.getElementById(DIALOG_ID);

const getInput = (dialog) => {
  if (!dialog) return null;
  return dialog.querySelector(".command > header input");
};

const isTextEntryElement = (element) => {
  if (!(element instanceof HTMLElement)) return false;
  if (element.isContentEditable) return true;
  return ["INPUT", "TEXTAREA", "SELECT"].includes(element.tagName);
};

const otherDialogOpen = () => Boolean(document.querySelector(`dialog[open]:not(#${DIALOG_ID})`));

const open = () => {
  const dialog = getDialog();
  if (!dialog || dialog.open || otherDialogOpen()) return;

  try {
    dialog.showModal();
  } catch {
    dialog.setAttribute("open", "");
  }

  const input = getInput(dialog);
  if (input) {
    input.value = "";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    input.focus();
  }
};

const close = () => {
  const dialog = getDialog();
  if (!dialog || !dialog.open) return;

  try {
    dialog.close();
  } catch {
    dialog.removeAttribute("open");
  }
};

const handleShortcutKeydown = (e) => {
  const activeElement = document.activeElement;
  const isCommandShortcut =
    e.key.toLowerCase() === "k" &&
    (e.metaKey || e.ctrlKey) &&
    !e.altKey &&
    !e.shiftKey;
  if (!isCommandShortcut || e.defaultPrevented || otherDialogOpen()) return;
  if (
    isTextEntryElement(activeElement) &&
    activeElement instanceof HTMLElement &&
    activeElement.id !== "command-search-input"
  ) {
    return;
  }

  e.preventDefault();
  e.stopPropagation();

  const dialog = getDialog();
  if (dialog && dialog.open) {
    close();
  } else {
    open();
  }
};

const handleTriggerClick = (e) => {
  if (!(e.target instanceof Element)) return;

  const trigger = e.target.closest(`[${TRIGGER_ATTR}]`);
  if (trigger) {
    e.preventDefault();
    open();
  }
};

const handleDialogClick = (e) => {
  const dialog = e.currentTarget;
  if (!(dialog instanceof HTMLElement)) return;

  if (e.target === dialog) {
    close();
    return;
  }

  if (!(e.target instanceof Element)) return;

  const link = e.target.closest("a[role='menuitem'], [role='menuitem'] a");
  if (link) {
    close();
  }
};

const handleDialogKeydown = (e) => {
  if (e.key !== "Escape") return;

  e.preventDefault();
  e.stopPropagation();
  close();
};

export const wireCommandPalette = () => {
  if (document.documentElement.dataset[DOCUMENT_BOUND_ATTR] !== "true") {
    document.addEventListener("keydown", handleShortcutKeydown);
    document.addEventListener("click", handleTriggerClick);
    document.documentElement.dataset[DOCUMENT_BOUND_ATTR] = "true";
  }

  const dialog = getDialog();
  if (!(dialog instanceof HTMLElement)) return;
  if (boundCommandDialogs.has(dialog)) return;

  dialog.addEventListener("click", handleDialogClick);
  dialog.addEventListener("keydown", handleDialogKeydown);
  boundCommandDialogs.add(dialog);
};
