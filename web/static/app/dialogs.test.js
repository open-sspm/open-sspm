import { beforeEach, describe, expect, it, vi } from "vitest";

import {
  openServerDialogs,
  wireDialogCloseButtons,
  wireDialogCloseNavigation,
  wireDialogOpenTriggers,
} from "open-sspm-app/dialogs.js";

const waitForAsyncWork = async () => {
  await Promise.resolve();
  await new Promise((resolve) => setTimeout(resolve, 25));
};

describe("dialogs", () => {
  beforeEach(() => {
    document.body.innerHTML = "";
    vi.restoreAllMocks();
  });

  it("falls back to the open attribute when showModal throws", () => {
    const dialog = document.createElement("dialog");
    dialog.setAttribute("data-open", "");
    const showModal = vi.fn(() => {
      throw new Error("boom");
    });
    Object.defineProperty(dialog, "showModal", { value: showModal, configurable: true });

    document.body.appendChild(dialog);

    openServerDialogs(document);

    expect(showModal).toHaveBeenCalledTimes(1);
    expect(dialog.hasAttribute("open")).toBe(true);
  });

  it("restores focus after close when dialog does not use close navigation", async () => {
    const trigger = document.createElement("button");
    trigger.type = "button";
    document.body.appendChild(trigger);

    const root = document.createElement("div");
    root.innerHTML = `
      <button type="button" data-dialog-open="#focus-dialog">Open</button>
      <dialog id="focus-dialog">
        <button type="button" data-dialog-close>Close</button>
      </dialog>
    `;
    document.body.appendChild(root);

    const dialog = root.querySelector("dialog");
    Object.defineProperty(dialog, "close", {
      value: function closeStub() {
        this.removeAttribute("open");
      },
      configurable: true,
    });

    trigger.focus();
    wireDialogOpenTriggers(root);
    root.querySelector("[data-dialog-open]").click();

    const focusSpy = vi.spyOn(trigger, "focus");
    wireDialogCloseButtons(root);
    root.querySelector("[data-dialog-close]").click();
    await waitForAsyncWork();

    expect(focusSpy).toHaveBeenCalled();
  });

  it("does not restore focus for dialogs with data-close-href", async () => {
    const trigger = document.createElement("button");
    trigger.type = "button";
    document.body.appendChild(trigger);

    const root = document.createElement("div");
    root.innerHTML = `
      <button type="button" data-dialog-open="#nav-dialog">Open</button>
      <dialog id="nav-dialog" data-close-href="/settings/connectors">
        <button type="button" data-dialog-close>Close</button>
      </dialog>
    `;
    document.body.appendChild(root);

    const dialog = root.querySelector("dialog");
    Object.defineProperty(dialog, "close", {
      value: function closeStub() {
        this.removeAttribute("open");
      },
      configurable: true,
    });

    trigger.focus();
    wireDialogOpenTriggers(root);
    root.querySelector("[data-dialog-open]").click();

    const focusSpy = vi.spyOn(trigger, "focus");
    wireDialogCloseButtons(root);
    root.querySelector("[data-dialog-close]").click();
    await waitForAsyncWork();

    expect(focusSpy).not.toHaveBeenCalled();
  });

  it("binds dialog close buttons only once", () => {
    const root = document.createElement("div");
    root.innerHTML = `
      <dialog open>
        <button type="button" data-dialog-close>Close</button>
      </dialog>
    `;
    document.body.appendChild(root);

    const dialog = root.querySelector("dialog");
    const closeSpy = vi.fn();
    Object.defineProperty(dialog, "close", { value: closeSpy, configurable: true });

    wireDialogCloseButtons(root);
    wireDialogCloseButtons(root);

    const closeButton = root.querySelector("[data-dialog-close]");
    closeButton.click();

    expect(closeSpy).toHaveBeenCalledTimes(1);
  });

  it("binds dialog open triggers only once", () => {
    const root = document.createElement("div");
    root.innerHTML = `
      <button type="button" data-dialog-open="#inside">Open</button>
      <dialog id="inside"></dialog>
    `;
    document.body.appendChild(root);

    const dialog = root.querySelector("#inside");
    const showModal = vi.fn(function showModalStub() {
      this.setAttribute("open", "");
    });
    Object.defineProperty(dialog, "showModal", { value: showModal, configurable: true });

    wireDialogOpenTriggers(root);
    wireDialogOpenTriggers(root);

    const trigger = root.querySelector("[data-dialog-open]");
    trigger.click();

    expect(showModal).toHaveBeenCalledTimes(1);
  });

  it("opens server dialogs in provided root and consumes data-open", () => {
    const root = document.createElement("div");
    root.innerHTML = `<dialog id="inside" data-open></dialog>`;
    document.body.appendChild(root);

    const outside = document.createElement("dialog");
    outside.id = "outside";
    outside.setAttribute("data-open", "");
    document.body.appendChild(outside);

    const insideDialog = root.querySelector("#inside");
    const insideShowModal = vi.fn(function insideShowModalStub() {
      this.setAttribute("open", "");
    });
    Object.defineProperty(insideDialog, "showModal", {
      value: insideShowModal,
      configurable: true,
    });

    const outsideShowModal = vi.fn(function outsideShowModalStub() {
      this.setAttribute("open", "");
    });
    Object.defineProperty(outside, "showModal", {
      value: outsideShowModal,
      configurable: true,
    });

    openServerDialogs(root);
    openServerDialogs(root);

    expect(insideShowModal).toHaveBeenCalledTimes(1);
    expect(outsideShowModal).toHaveBeenCalledTimes(0);
    expect(insideDialog.hasAttribute("data-open")).toBe(false);
  });

  it("binds close-navigation cancel handlers only within the provided root", () => {
    const root = document.createElement("div");
    root.innerHTML = `<dialog id="inside" data-close-href="/settings/connector-health"></dialog>`;
    document.body.appendChild(root);

    const outside = document.createElement("dialog");
    outside.id = "outside";
    outside.setAttribute("data-close-href", "/settings/connectors");
    document.body.appendChild(outside);

    const insideDialog = root.querySelector("#inside");
    wireDialogCloseNavigation(root);

    const insideCancel = new Event("cancel", { cancelable: true });
    insideDialog.dispatchEvent(insideCancel);
    expect(insideCancel.defaultPrevented).toBe(true);

    const outsideCancel = new Event("cancel", { cancelable: true });
    outside.dispatchEvent(outsideCancel);
    expect(outsideCancel.defaultPrevented).toBe(false);
  });

  it("ignores cross-origin close-href navigation targets", () => {
    const startHref = window.location.href;
    const root = document.createElement("div");
    root.innerHTML = `<dialog id="inside" data-close-href="https://example.com/settings/connectors"></dialog>`;
    document.body.appendChild(root);

    const insideDialog = root.querySelector("#inside");
    wireDialogCloseNavigation(root);
    insideDialog.dispatchEvent(new Event("close"));

    expect(window.location.href).toBe(startHref);
  });

  it("re-binds dialog open and close controls restored from an HTML snapshot", () => {
    document.body.innerHTML = `
      <button type="button" data-dialog-open="#snapshot-dialog">Open</button>
      <dialog id="snapshot-dialog">
        <button type="button" data-dialog-close>Close</button>
      </dialog>
    `;

    wireDialogOpenTriggers(document);
    wireDialogCloseButtons(document);
    const snapshot = document.body.innerHTML;

    document.body.innerHTML = snapshot;
    wireDialogOpenTriggers(document);
    wireDialogCloseButtons(document);

    const dialog = document.getElementById("snapshot-dialog");
    Object.defineProperty(dialog, "showModal", {
      value: function showModalStub() {
        this.setAttribute("open", "");
      },
      configurable: true,
    });
    Object.defineProperty(dialog, "close", {
      value: function closeStub() {
        this.removeAttribute("open");
      },
      configurable: true,
    });

    document.querySelector("[data-dialog-open]").click();
    expect(dialog.hasAttribute("open")).toBe(true);

    document.querySelector("[data-dialog-close]").click();
    expect(dialog.hasAttribute("open")).toBe(false);
  });
});
