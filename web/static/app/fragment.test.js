import { beforeEach, describe, expect, it, vi } from "vitest";

import {
  initFragment,
  wireAutosubmit,
  wireDiscoveryGovernanceDisposition,
  wireRowLinks,
} from "open-sspm-app/fragment.js";

describe("fragment", () => {
  beforeEach(() => {
    document.body.innerHTML = "";
    vi.restoreAllMocks();
    delete window.htmx;
  });

  it("uses requestSubmit when available", () => {
    document.body.innerHTML = `
      <form id="f">
        <select id="s" data-autosubmit>
          <option>One</option>
        </select>
      </form>
    `;

    const form = document.getElementById("f");
    const requestSubmitSpy = vi.fn();
    Object.defineProperty(form, "requestSubmit", { value: requestSubmitSpy, configurable: true });

    wireAutosubmit(document);

    const select = document.getElementById("s");
    select.dispatchEvent(new Event("change", { bubbles: true }));

    expect(requestSubmitSpy).toHaveBeenCalledTimes(1);
  });

  it("falls back to submit when requestSubmit is unavailable", () => {
    document.body.innerHTML = `
      <form id="f">
        <input id="i" data-autosubmit />
      </form>
    `;

    const form = document.getElementById("f");
    Object.defineProperty(form, "requestSubmit", { value: undefined, configurable: true });

    const submitSpy = vi.fn();
    Object.defineProperty(form, "submit", { value: submitSpy, configurable: true });

    wireAutosubmit(document);

    const input = document.getElementById("i");
    input.dispatchEvent(new Event("change", { bubbles: true }));

    expect(submitSpy).toHaveBeenCalledTimes(1);
  });

  it("shows replacement fields immediately when discovery disposition changes to replace", () => {
    document.body.innerHTML = `
      <form>
        <select id="disposition" data-discovery-review-disposition>
          <option value="under_review" selected>Under review</option>
          <option value="replace">Replace</option>
        </select>
        <div id="replacement-fields" data-discovery-replacement-fields hidden>
          <input type="search" name="replacement_query" />
        </div>
      </form>
    `;

    wireDiscoveryGovernanceDisposition(document);

    const disposition = document.getElementById("disposition");
    const replacementFields = document.getElementById("replacement-fields");

    expect(replacementFields.hidden).toBe(true);

    disposition.value = "replace";
    disposition.dispatchEvent(new Event("change", { bubbles: true }));

    expect(replacementFields.hidden).toBe(false);
  });

  it("adds fallback keyboard semantics to anchorless rows", () => {
    document.body.innerHTML = `
      <table>
        <tbody>
          <tr id="row" data-row-href="/credentials/42"><td>Credential 42</td></tr>
        </tbody>
      </table>
    `;

    const openSpy = vi.spyOn(window, "open").mockImplementation(() => null);

    wireRowLinks(document);

    const row = document.getElementById("row");
    row.dispatchEvent(new MouseEvent("click", { bubbles: true, button: 0, ctrlKey: true }));

    expect(row.getAttribute("role")).toBe("link");
    expect(row.getAttribute("tabindex")).toBe("0");
    expect(openSpy).toHaveBeenCalledWith("/credentials/42", "_blank", "noopener");
  });

  it("leaves keyboard and link semantics to a row's primary anchor", () => {
    document.body.innerHTML = `
      <table>
        <tbody>
          <tr id="row" data-row-href="/credentials/42">
            <td><a id="primary" href="/credentials/42">Credential 42</a></td>
          </tr>
        </tbody>
      </table>
    `;

    wireRowLinks(document);

    const row = document.getElementById("row");
    const primary = document.getElementById("primary");
    const clickSpy = vi.fn();
    Object.defineProperty(primary, "click", { value: clickSpy, configurable: true });

    expect(row.hasAttribute("role")).toBe(false);
    expect(row.hasAttribute("tabindex")).toBe(false);
    expect(document.querySelectorAll("a[href], [tabindex='0']")).toHaveLength(1);

    row.dispatchEvent(new KeyboardEvent("keydown", { bubbles: true, key: "Enter" }));
    expect(clickSpy).not.toHaveBeenCalled();
  });

  it("uses the primary row anchor for normal row navigation", () => {
    document.body.innerHTML = `
      <table>
        <tbody>
          <tr id="row" data-row-href="/credentials/42">
            <td><a id="primary" href="/credentials/42">Credential 42</a></td>
            <td><a id="secondary" href="/credentials/42/export">Export</a></td>
          </tr>
        </tbody>
      </table>
    `;

    const row = document.getElementById("row");
    const primary = document.getElementById("primary");
    const clickSpy = vi.fn();
    Object.defineProperty(primary, "click", { value: clickSpy, configurable: true });

    wireRowLinks(document);

    row.dispatchEvent(new MouseEvent("click", { bubbles: true, button: 0 }));

    expect(clickSpy).toHaveBeenCalledTimes(1);
  });

  it("does not hijack clicks on interactive elements inside row links", () => {
    document.body.innerHTML = `
      <table>
        <tbody>
          <tr data-row-href="/credentials/42">
            <td><a id="inner" href="/credentials/42">Credential 42</a></td>
          </tr>
        </tbody>
      </table>
    `;

    const openSpy = vi.spyOn(window, "open").mockImplementation(() => null);

    wireRowLinks(document);

    const inner = document.getElementById("inner");
    inner.addEventListener("click", (event) => event.preventDefault());
    inner.dispatchEvent(new MouseEvent("click", { bubbles: true, cancelable: true, button: 0, ctrlKey: true }));

    expect(openSpy).not.toHaveBeenCalled();
  });

  it("auto-opens dialogs swapped into a fragment root once", () => {
    const root = document.createElement("div");
    root.innerHTML = `
      <dialog id="connector-health-errors-modal" data-open>
        <button type="button" data-dialog-close>Close</button>
      </dialog>
    `;
    document.body.appendChild(root);

    const dialog = root.querySelector("dialog");
    const showModalSpy = vi.fn(function showModalStub() {
      this.setAttribute("open", "");
    });
    Object.defineProperty(dialog, "showModal", { value: showModalSpy, configurable: true });

    initFragment(root);
    initFragment(root);

    expect(showModalSpy).toHaveBeenCalledTimes(1);
    expect(dialog.hasAttribute("data-open")).toBe(false);
  });

  it("re-binds autosubmit, discovery disposition, and row links on history-restored DOM snapshots", () => {
    document.body.innerHTML = `
      <form id="f">
        <select id="s" data-autosubmit><option value="1">One</option></select>
        <select id="disposition" data-discovery-review-disposition>
          <option value="under_review" selected>Under review</option>
          <option value="replace">Replace</option>
        </select>
        <div id="replacement-fields" data-discovery-replacement-fields hidden></div>
      </form>
      <table><tbody><tr id="row" data-row-href="/credentials/42"><td>Credential 42</td></tr></tbody></table>
    `;

    initFragment(document);
    const snapshot = document.body.innerHTML;

    document.body.innerHTML = snapshot;
    initFragment(document);

    const form = document.getElementById("f");
    const requestSubmitSpy = vi.fn();
    Object.defineProperty(form, "requestSubmit", { value: requestSubmitSpy, configurable: true });
    document.getElementById("s").dispatchEvent(new Event("change", { bubbles: true }));
    expect(requestSubmitSpy).toHaveBeenCalledTimes(1);

    const disposition = document.getElementById("disposition");
    disposition.value = "replace";
    disposition.dispatchEvent(new Event("change", { bubbles: true }));
    expect(document.getElementById("replacement-fields").hidden).toBe(false);

    const openSpy = vi.spyOn(window, "open").mockImplementation(() => null);
    document.getElementById("row").dispatchEvent(new MouseEvent("click", { bubbles: true, button: 0, ctrlKey: true }));
    expect(openSpy).toHaveBeenCalledWith("/credentials/42", "_blank", "noopener");
  });
});
