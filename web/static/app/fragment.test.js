import { beforeEach, describe, expect, it, vi } from "vitest";

import { initFragment, wireRowLinks } from "open-sspm-app/fragment.js";

describe("fragment", () => {
  beforeEach(() => {
    document.body.innerHTML = "";
    vi.restoreAllMocks();
    delete window.htmx;
  });

  it("only submits fields for the active connector mode and keeps unsaved edits when switching back", () => {
    document.body.innerHTML = `
      <form>
        <select name="mode" data-connector-mode>
          <option value="polling">Polling</option>
          <option value="hook">Hook</option>
          <option value="hybrid">Hybrid</option>
        </select>
        <p data-connector-modes="polling">Polling warning</p>
        <fieldset data-connector-modes="hook hybrid"><input name="hook"></fieldset>
        <fieldset data-connector-modes="hybrid"><input name="second"></fieldset>
      </form>
    `;
    const form = document.querySelector("form");
    const mode = form.querySelector("select");
    const change = (newMode) => {
      mode.value = newMode;
      mode.dispatchEvent(new Event("change", { bubbles: true }));
      return Object.fromEntries(new FormData(form));
    };
    initFragment(document);
    expect(new FormData(form).has("hook")).toBe(false);
    expect(form.querySelector("fieldset").hidden).toBe(true);
    expect(change("hook")).toEqual({ mode: "hook", hook: "" });
    form.querySelector("[name=hook]").value = "draft";
    expect(form.querySelector("p").hidden).toBe(true);
    expect(change("polling")).toEqual({ mode: "polling" });
    expect(form.querySelector("p").hidden).toBe(false);
    expect(change("hybrid")).toEqual({ mode: "hybrid", hook: "draft", second: "" });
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

  it("re-binds autosubmit, discovery disposition, and row links on history-restored DOM snapshots", () => {
    document.body.innerHTML = `
      <form id="f">
        <select id="s" data-autosubmit><option value="1">One</option></select>
        <select id="disposition" data-discovery-review-disposition>
          <option value="under_review" selected>Under review</option>
          <option value="replace">Replace</option>
        </select>
        <div id="replacement-fields" data-discovery-replacement-fields hidden></div>
        <details data-discovery-follow-up><summary>Follow-up</summary><input name="follow_up_due_date" value="2026-07-14" /></details>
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

    const replacementFields = document.getElementById("replacement-fields");
    expect(replacementFields.hidden).toBe(true);
    const disposition = document.getElementById("disposition");
    disposition.value = "replace";
    disposition.dispatchEvent(new Event("change", { bubbles: true }));
    expect(replacementFields.hidden).toBe(false);
    const followUp = form.querySelector("details");
    expect(followUp.open).toBe(true);
    disposition.value = "under_review";
    disposition.dispatchEvent(new Event("change", { bubbles: true }));
    expect(replacementFields.hidden).toBe(true);
    expect(followUp.open).toBe(true);
    expect(form.elements.follow_up_due_date.value).toBe("2026-07-14");

    const openSpy = vi.spyOn(window, "open").mockImplementation(() => null);
    document.getElementById("row").dispatchEvent(new MouseEvent("click", { bubbles: true, button: 0, ctrlKey: true }));
    expect(openSpy).toHaveBeenCalledWith("/credentials/42", "_blank", "noopener");
  });
});
