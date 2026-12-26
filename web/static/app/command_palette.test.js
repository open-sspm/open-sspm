import { beforeEach, describe, expect, it } from "vitest";

import { wireCommandPalette } from "open-sspm-app/command_palette.js";

const renderPalette = ({ open = false } = {}) => {
  document.body.innerHTML = `
    <button id="trigger" data-command-palette-trigger>Search</button>
    <input id="editor" type="text" />
    <dialog id="command-palette" ${open ? "open" : ""}>
      <div>
        <div class="command">
          <header><input id="command-search-input" /></header>
          <div role="menu">
            <a role="menuitem" href="/settings">Settings</a>
          </div>
        </div>
      </div>
    </dialog>
  `;
  const dialog = document.getElementById("command-palette");
  dialog.showModal = () => {
    dialog.setAttribute("open", "");
  };
  dialog.close = () => {
    dialog.removeAttribute("open");
    dialog.dispatchEvent(new Event("close"));
  };
  return dialog;
};

describe("command palette", () => {
  beforeEach(() => {
    document.documentElement.dataset.commandPaletteListenersBound = "";
    document.body.innerHTML = "";
  });

  it("opens and toggles closed with Ctrl+K and Cmd+K and focuses its search input", () => {
    const dialog = renderPalette();
    const trigger = document.getElementById("trigger");
    const input = document.getElementById("command-search-input");
    wireCommandPalette();
    trigger.focus();

    const ctrlK = new KeyboardEvent("keydown", { key: "k", ctrlKey: true, cancelable: true });
    document.dispatchEvent(ctrlK);
    expect(ctrlK.defaultPrevented).toBe(true);
    expect(dialog.hasAttribute("open")).toBe(true);
    expect(document.activeElement).toBe(input);

    const cmdK = new KeyboardEvent("keydown", { key: "k", metaKey: true, cancelable: true });
    document.dispatchEvent(cmdK);
    expect(cmdK.defaultPrevented).toBe(true);
    expect(dialog.hasAttribute("open")).toBe(false);
  });

  it("leaves keyboard and pointer shortcuts to an open connector dialog", () => {
    const palette = renderPalette();
    wireCommandPalette();
    const settings = document.createElement("dialog");
    settings.setAttribute("open", "");
    settings.innerHTML = "<button>Close</button>";
    document.body.append(settings);
    const close = settings.querySelector("button");
    close.focus();
    const key = new KeyboardEvent("keydown", { key: "k", ctrlKey: true, bubbles: true, cancelable: true });
    close.dispatchEvent(key);
    document.getElementById("trigger").click();
    expect(key.defaultPrevented).toBe(false);
    expect(document.activeElement).toBe(close);
    expect(palette.open).toBe(false);
    settings.remove();
    document.getElementById("trigger").click();
    expect(palette.open).toBe(true);
  });

  it("does not hijack Ctrl+K while focused in unrelated text entry controls", () => {
    const dialog = renderPalette();
    const editor = document.getElementById("editor");
    wireCommandPalette();
    editor.focus();

    const ctrlK = new KeyboardEvent("keydown", { key: "k", ctrlKey: true, cancelable: true });
    document.dispatchEvent(ctrlK);

    expect(ctrlK.defaultPrevented).toBe(false);
    expect(dialog.hasAttribute("open")).toBe(false);
    expect(document.activeElement).toBe(editor);
  });

  it("keeps Escape dismissal working after restoring a cached HTML snapshot", () => {
    renderPalette({ open: true });
    wireCommandPalette();
    const snapshot = document.body.innerHTML;

    document.body.innerHTML = snapshot;
    const restored = document.getElementById("command-palette");
    restored.close = () => {
      restored.removeAttribute("open");
      restored.dispatchEvent(new Event("close"));
    };
    wireCommandPalette();

    const event = new KeyboardEvent("keydown", { key: "Escape", bubbles: true, cancelable: true });
    restored.dispatchEvent(event);

    expect(event.defaultPrevented).toBe(true);
    expect(restored.hasAttribute("open")).toBe(false);
  });

  it("ignores synthetic keydown events without a string key such as browser autofill", () => {
    const dialog = renderPalette();
    wireCommandPalette();

    const autofillEvent = new Event("keydown", { bubbles: true, cancelable: true });
    expect(() => document.dispatchEvent(autofillEvent)).not.toThrow();
    expect(autofillEvent.defaultPrevented).toBe(false);
    expect(dialog.hasAttribute("open")).toBe(false);
  });
});
