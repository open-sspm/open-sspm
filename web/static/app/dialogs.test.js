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

const stubDialog = (dialog, { showModalImpl, closeImpl } = {}) => {
  const showModal = vi.fn(
    showModalImpl ||
      function showModalStub() {
        this.setAttribute("open", "");
      },
  );
  const close = vi.fn(
    closeImpl ||
      function closeStub() {
        this.removeAttribute("open");
      },
  );
  Object.defineProperty(dialog, "showModal", { value: showModal, configurable: true });
  Object.defineProperty(dialog, "close", { value: close, configurable: true });
  return { showModal, close };
};

describe("dialogs", () => {
  beforeEach(() => {
    document.body.innerHTML = "";
    vi.restoreAllMocks();
  });

  it("falls back to the open attribute when showModal throws", () => {
    const dialog = document.createElement("dialog");
    dialog.setAttribute("data-open", "");
    const { showModal } = stubDialog(dialog, {
      showModalImpl: () => {
        throw new Error("boom");
      },
    });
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
    stubDialog(root.querySelector("dialog"));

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
    stubDialog(root.querySelector("dialog"));

    trigger.focus();
    wireDialogOpenTriggers(root);
    root.querySelector("[data-dialog-open]").click();

    const focusSpy = vi.spyOn(trigger, "focus");
    wireDialogCloseButtons(root);
    root.querySelector("[data-dialog-close]").click();
    await waitForAsyncWork();

    expect(focusSpy).not.toHaveBeenCalled();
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
    const { showModal: insideShowModal } = stubDialog(insideDialog);
    const { showModal: outsideShowModal } = stubDialog(outside);

    openServerDialogs(root);
    openServerDialogs(root);

    expect(insideShowModal).toHaveBeenCalledTimes(1);
    expect(outsideShowModal).toHaveBeenCalledTimes(0);
    expect(insideDialog.hasAttribute("data-open")).toBe(false);
  });

  it("binds root-scoped close-navigation handlers and allows Escape dismissal when navigation is skipped", () => {
    const startHref = window.location.href;
    const root = document.createElement("div");
    const makeDialog = (id, closeHref) => {
      const dialog = document.createElement("dialog");
      dialog.id = id;
      dialog.setAttribute("data-close-href", closeHref);
      return dialog;
    };
    const crossOriginDialog = makeDialog("cross-origin", "https://example.com/settings/connectors");
    const sameURLDialog = makeDialog(
      "same-url",
      window.location.pathname + window.location.search + window.location.hash,
    );
    const hashOnlyDialog = makeDialog(
      "hash-only",
      window.location.pathname + window.location.search + "#connector-okta-configure",
    );
    root.append(crossOriginDialog, sameURLDialog, hashOnlyDialog);
    document.body.appendChild(root);

    const outside = makeDialog("outside", "/settings/connectors");
    document.body.appendChild(outside);

    wireDialogCloseNavigation(root);

    const crossOriginCancel = new Event("cancel", { cancelable: true });
    crossOriginDialog.dispatchEvent(crossOriginCancel);
    crossOriginDialog.dispatchEvent(new Event("close"));
    expect(crossOriginCancel.defaultPrevented).toBe(false);
    expect(window.location.href).toBe(startHref);

    const sameURLCancel = new Event("cancel", { cancelable: true });
    sameURLDialog.dispatchEvent(sameURLCancel);
    expect(sameURLCancel.defaultPrevented).toBe(false);
    expect(window.location.href).toBe(startHref);

    const hashOnlyCancel = new Event("cancel", { cancelable: true });
    hashOnlyDialog.dispatchEvent(hashOnlyCancel);
    expect(hashOnlyCancel.defaultPrevented).toBe(false);
    expect(window.location.hash).toBe("#connector-okta-configure");

    const outsideCancel = new Event("cancel", { cancelable: true });
    outside.dispatchEvent(outsideCancel);
    expect(outsideCancel.defaultPrevented).toBe(false);
  });

  it("re-binds dialog open and close controls once after restoring an HTML snapshot", () => {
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
    wireDialogOpenTriggers(document);
    wireDialogCloseButtons(document);
    wireDialogCloseButtons(document);

    const dialog = document.getElementById("snapshot-dialog");
    const { showModal, close } = stubDialog(dialog);

    document.querySelector("[data-dialog-open]").click();
    expect(showModal).toHaveBeenCalledTimes(1);
    expect(dialog.hasAttribute("open")).toBe(true);

    document.querySelector("[data-dialog-close]").click();
    expect(close).toHaveBeenCalledTimes(1);
    expect(dialog.hasAttribute("open")).toBe(false);
  });
});
