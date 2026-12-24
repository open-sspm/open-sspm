import { beforeEach, describe, expect, it, vi } from "vitest";

import "open-sspm-app/components/command.js";
import { start, stop } from "open-sspm-app/components/registry.js";

describe("command component", () => {
  beforeEach(() => {
    stop();
    document.body.innerHTML = "";
    HTMLElement.prototype.scrollIntoView ??= () => {};
  });

  it("keeps forced items visible while filtering", () => {
    document.body.innerHTML = `
      <div class="command">
        <header><input type="text" /></header>
        <div role="menu">
          <button role="menuitem" data-filter="aws github" aria-hidden="false">
            Match
          </button>
          <button role="menuitem" data-filter="notice" data-force aria-hidden="false">
            Forced notice
          </button>
          <button role="menuitem" data-filter="okta" aria-hidden="false">
            Hidden item
          </button>
        </div>
      </div>
    `;

    start();

    const input = document.querySelector("header input");
    const [match, forced, hidden] = document.querySelectorAll('[role="menuitem"]');

    input.value = "git";
    input.dispatchEvent(new Event("input", { bubbles: true }));

    expect(match.getAttribute("aria-hidden")).toBe("false");
    expect(forced.getAttribute("aria-hidden")).toBe("false");
    expect(hidden.getAttribute("aria-hidden")).toBe("true");
  });

  it("opens the first available search result on Enter and respects arrow navigation", () => {
    document.body.innerHTML = `
      <div class="command">
        <header><input value="al" /></header>
        <div id="results" role="menu" data-command-query="al">
          <div role="menuitem" aria-disabled="true">Notice</div>
          <button id="alex" role="menuitem">Alex</button>
          <button id="ali" role="menuitem">Ali</button>
        </div>
      </div>
    `;
    const input = document.querySelector("input");
    const opened = vi.fn();
    document.querySelector('[role="menu"]').addEventListener("click", e => opened(e.target.textContent));
    start();

    input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", isComposing: true }));
    expect(opened).not.toHaveBeenCalled();
    expect(input.getAttribute("aria-activedescendant")).toBe("alex");
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter" }));
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowDown" }));
    expect(input.getAttribute("aria-activedescendant")).toBe("ali");
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter" }));
    expect(opened.mock.calls).toEqual([["Alex"], ["Ali"]]);
  });

  it("does not open stale actions while search results are replaced around the same input", async () => {
    document.body.innerHTML = `
      <div class="command">
        <header><input value="al" /></header>
        <div id="results" role="menu" data-command-query="al">
          <button id="action" role="menuitem" data-force data-filter="al">Search for al</button>
        </div>
      </div>
    `;
    const input = document.querySelector("input");
    const opened = vi.fn();
    document.querySelector("button").addEventListener("click", opened);
    start();

    input.value = "team";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    expect(input.getAttribute("aria-activedescendant")).toBeNull();
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowDown" }));
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter" }));
    expect(opened).not.toHaveBeenCalled();

    const refreshed = document.createElement("div");
    refreshed.className = "command";
    refreshed.innerHTML = `
      <header></header>
      <div id="results" role="menu" data-command-query="team">
        <button id="action" role="menuitem">Team settings</button>
      </div>
    `;
    const latest = vi.fn();
    refreshed.querySelector("button").addEventListener("click", latest);
    refreshed.querySelector("header").append(input);
    document.body.replaceChildren(refreshed);
    await Promise.resolve();
    expect(input.getAttribute("aria-controls")).toBe("results");
    expect(input.getAttribute("aria-activedescendant")).toBe("action");
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter" }));
    expect(latest).toHaveBeenCalledOnce();
    expect(opened).not.toHaveBeenCalled();

    input.value = "";
    input.dispatchEvent(new Event("input", { bubbles: true }));
    const empty = document.createElement("div");
    empty.className = "command";
    empty.innerHTML = "<header></header>";
    empty.querySelector("header").append(input);
    document.body.replaceChildren(empty);
    await Promise.resolve();
    expect(input.getAttribute("aria-controls")).toBeNull();
    expect(input.getAttribute("aria-activedescendant")).toBeNull();
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter" }));
    expect(latest).toHaveBeenCalledOnce();
  });
});
