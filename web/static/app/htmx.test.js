import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";

import { bindGlobalListenersOnce } from "open-sspm-app/htmx.js";

const waitForAsyncWork = async () => {
  await Promise.resolve();
  await new Promise((resolve) => setTimeout(resolve, 25));
};

const renderBusyFixture = ({ withCard = false, targetHtml = '<div id="target"></div>' } = {}) => {
  const inner = withCard ? `<article id="card" class="card">${targetHtml}</article>` : targetHtml;
  document.body.innerHTML = `
    <main id="main" data-main-content data-busy-region>${inner}</main>
    <div id="busy-indicator" data-htmx-busy-indicator hidden aria-hidden="true"></div>
  `;
  return {
    region: document.getElementById("main"),
    card: document.getElementById("card"),
    target: document.getElementById("target"),
    indicator: document.getElementById("busy-indicator"),
  };
};

const dispatchHtmx = (type, detail, { target = document, bubbles = false, cancelable = false } = {}) => {
  const event = new CustomEvent(type, { bubbles, cancelable, detail });
  target.dispatchEvent(event);
  return event;
};

const mockXhr = ({ status = 200, responseText = "", contentType = "text/html; charset=utf-8", headers = {} } = {}) => ({
  status,
  responseText,
  getResponseHeader: (name) => {
    if (name === "Content-Type") return contentType;
    return headers[name] ?? "";
  },
});

describe("htmx integration wiring", () => {
  beforeAll(() => {
    document.documentElement.dataset.openSspmAppListenersBound = "false";
    bindGlobalListenersOnce({ initGlobal: vi.fn() });
  });

  beforeEach(() => {
    document.body.innerHTML = "";
    vi.restoreAllMocks();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("increments and decrements busy state on target, card, region, and debounced indicator", () => {
    vi.useFakeTimers();
    const { region, card, target, indicator } = renderBusyFixture({ withCard: true });
    const xhr = new XMLHttpRequest();

    dispatchHtmx("htmx:beforeRequest", { xhr, target, elt: target, requestConfig: {} });

    expect(target.getAttribute("aria-busy")).toBe("true");
    expect(card.getAttribute("aria-busy")).toBe("true");
    expect(region.getAttribute("aria-busy")).toBe("true");
    expect(document.documentElement.dataset.htmxBusy).toBe("true");
    expect(indicator.hidden).toBe(true);
    expect(indicator.getAttribute("aria-hidden")).toBe("true");

    vi.advanceTimersByTime(150);

    expect(indicator.hidden).toBe(false);
    expect(indicator.getAttribute("aria-hidden")).toBe("false");

    dispatchHtmx("htmx:afterRequest", { xhr, failed: true });

    expect(target.getAttribute("aria-busy")).toBe("false");
    expect(card.getAttribute("aria-busy")).toBe("false");
    expect(region.getAttribute("aria-busy")).toBe("false");
    expect(document.documentElement.dataset.htmxBusy).toBe("false");
    expect(indicator.hidden).toBe(true);
    expect(indicator.getAttribute("aria-hidden")).toBe("true");
  });

  it("uses one local progress slot and announces the updated result count", () => {
    vi.useFakeTimers();
    const { target, indicator } = renderBusyFixture({
      targetHtml: '<div id="target"><span data-results-count>20 results</span><span data-results-progress>Updating…</span><p>Previous row</p></div>',
    });
    const announcer = document.createElement("div");
    announcer.setAttribute("data-results-announcer", "");
    document.body.append(announcer);
    const xhr = mockXhr();
    dispatchHtmx("htmx:beforeRequest", { xhr, target, elt: target, requestConfig: {} });
    vi.advanceTimersByTime(180);
    expect(indicator.hidden).toBe(true);
    expect(target.querySelector("[data-active]").textContent).toBe("Updating…");
    expect(target.textContent).toContain("Previous row");
    target.querySelector("[data-results-count]").textContent = "3 results";
    dispatchHtmx("htmx:afterSwap", { xhr, target }, { target, bubbles: true });
    expect(announcer.textContent).toBe("3 results");
    expect(target.querySelector("[data-active]")).toBeNull();
  });

  it("clears a completed local status while another table is still updating", () => {
    vi.useFakeTimers();
    const { target, indicator } = renderBusyFixture({
      targetHtml: '<div id="target"><span data-results-progress>Updating…</span></div>',
    });
    const second = target.cloneNode(true);
    second.id = "second";
    target.after(second);
    const firstRequest = mockXhr();
    const secondRequest = mockXhr();
    dispatchHtmx("htmx:beforeRequest", { xhr: firstRequest, target, elt: target });
    dispatchHtmx("htmx:beforeRequest", { xhr: secondRequest, target: second, elt: second });
    vi.advanceTimersByTime(180);
    dispatchHtmx("htmx:sendAbort", { xhr: firstRequest });
    expect(target.querySelector("[data-active]")).toBeNull();
    expect(second.querySelector("[data-active]")?.textContent).toBe("Updating…");
    expect(indicator.hidden).toBe(true);
    dispatchHtmx("htmx:afterRequest", { xhr: secondRequest });
    expect(second.querySelector("[data-active]")).toBeNull();
  });

  it("does not flash the global indicator for fast requests", () => {
    vi.useFakeTimers();
    const { target, indicator } = renderBusyFixture();
    const xhr = new XMLHttpRequest();

    dispatchHtmx("htmx:beforeRequest", { xhr, target, elt: target, requestConfig: {} });
    dispatchHtmx("htmx:afterRequest", { xhr, failed: true });
    vi.advanceTimersByTime(150);

    expect(document.documentElement.dataset.htmxBusy).toBe("false");
    expect(indicator.hidden).toBe(true);
    expect(indicator.getAttribute("aria-hidden")).toBe("true");
  });

  it("adds the CSRF meta token to every HTMX request", () => {
    document.head.innerHTML = `<meta name="csrf-token" content="csrf-123" />`;
    const detail = { headers: {}, parameters: {}, triggeringEvent: new Event("submit") };

    dispatchHtmx("htmx:configRequest", detail);

    expect(detail.headers["X-CSRF-Token"]).toBe("csrf-123");
  });

  it("preserves the committed query on change-triggered enter-only forms", () => {
    document.body.innerHTML = `
      <form id="filters" data-enter-only-query="q">
        <input id="query" type="search" name="q" value="applied" />
        <select name="status"><option value="">All</option><option value="active">Active</option></select>
      </form>
    `;
    const query = document.getElementById("query");
    query.value = "draft";
    const detail = {
      elt: document.getElementById("filters"),
      parameters: { q: query.value, status: "active" },
      triggeringEvent: new Event("change"),
    };

    dispatchHtmx("htmx:configRequest", detail);

    expect(detail.parameters.q).toBe("applied");
    expect(detail.parameters.status).toBe("active");
  });

  it("removes empty committed queries from change-triggered enter-only forms", () => {
    document.body.innerHTML = `
      <form id="filters" data-enter-only-query="q">
        <input id="query" type="search" name="q" value="" />
        <select name="status"><option value="">All</option><option value="active">Active</option></select>
      </form>
    `;
    const query = document.getElementById("query");
    query.value = "draft";
    const detail = {
      elt: document.getElementById("filters"),
      parameters: { q: query.value, status: "active" },
      triggeringEvent: new Event("change"),
    };

    dispatchHtmx("htmx:configRequest", detail);

    expect("q" in detail.parameters).toBe(false);
    expect(detail.parameters.status).toBe("active");
  });

  it("keeps the live query and collapses duplicates on submit-triggered enter-only forms", () => {
    document.body.innerHTML = `
      <form id="filters" data-enter-only-query="q">
        <input id="query" type="search" name="q" value="applied" />
      </form>
    `;
    const form = document.getElementById("filters");
    const query = document.getElementById("query");
    query.value = "draft";

    const liveDetail = { elt: form, parameters: { q: query.value }, triggeringEvent: new Event("submit") };
    dispatchHtmx("htmx:configRequest", liveDetail);
    expect(liveDetail.parameters.q).toBe("draft");

    query.value = "Toni";
    const dupDetail = { elt: form, parameters: { q: ["", "Toni"] }, triggeringEvent: new Event("submit") };
    dispatchHtmx("htmx:configRequest", dupDetail);
    expect(dupDetail.parameters.q).toBe("Toni");

    document.body.innerHTML = `<form id="plain"><input id="pq" name="q" value="applied" /></form>`;
    document.getElementById("pq").value = "draft";
    const plainDetail = { elt: document.getElementById("plain"), parameters: { q: "draft" }, triggeringEvent: new Event("change") };
    dispatchHtmx("htmx:configRequest", plainDetail);
    expect(plainDetail.parameters.q).toBe("draft");
  });

  it("preserves a filter hint's canonical query instead of applying draft text", () => {
    document.body.innerHTML = `
      <form data-enter-only-query="q">
        <input id="query" type="search" name="q" value="applied" />
        <a id="hint" href="/items?q=applied&amp;status=active" hx-get="/items?q=applied&amp;status=active">Active</a>
      </form>
    `;
    document.getElementById("query").value = "draft";
    const detail = {
      elt: document.getElementById("hint"),
      parameters: { q: "applied", status: "active" },
      triggeringEvent: new MouseEvent("click"),
    };

    dispatchHtmx("htmx:configRequest", detail);

    expect(detail.parameters).toEqual({ q: "applied", status: "active" });
  });

  it("normalizes submitted query values in FormData parameters", () => {
    document.body.innerHTML = `
      <form id="filters" data-enter-only-query="q">
        <input id="query" type="search" name="q" value="" />
      </form>
    `;
    document.getElementById("query").value = "Toni";
    const parameters = new FormData();
    parameters.append("q", "");
    parameters.append("q", "Toni");

    dispatchHtmx("htmx:configRequest", {
      elt: document.getElementById("filters"),
      parameters,
      triggeringEvent: new Event("submit"),
    });

    expect(parameters.getAll("q")).toEqual(["Toni"]);
  });

  it.each([
    [
      "swaps 422 HTML validation fragments",
      { status: 422, responseText: `<div role="alert">Fix this field</div>` },
      undefined,
      true,
    ],
    [
      "swaps 401 HTML invalid-login fragments",
      { status: 401, responseText: `<div id="login-form-shell"><div role="alert">Invalid email or password.</div></div>` },
      undefined,
      true,
    ],
    [
      "blocks plain-text 400 error bodies",
      { status: 400, responseText: "unexpected HTMX target", contentType: "text/plain; charset=utf-8" },
      undefined,
      false,
    ],
    [
      "swaps marked 404 error pages for boosted navigation",
      { status: 404, responseText: `<!doctype html><html><body><main>Page not found</main></body></html>`, headers: { "X-Open-SSPM-Error-Page": "1" } },
      { boosted: true },
      true,
    ],
    [
      "blocks marked 404 error pages for non-boosted targeted regions",
      { status: 404, responseText: `<!doctype html><html><body><main>Page not found</main></body></html>`, headers: { "X-Open-SSPM-Error-Page": "1" } },
      { boosted: false },
      false,
    ],
    [
      "blocks unmarked 500 server errors for boosted navigation",
      { status: 500, responseText: `<section>Fragment failure</section>` },
      { boosted: true },
      false,
    ],
  ])("beforeSwap policy %s", (_label, xhrInit, requestConfig, wantSwap) => {
    const detail = {
      shouldSwap: false,
      isError: true,
      ...(requestConfig ? { requestConfig } : {}),
      xhr: mockXhr(xhrInit),
    };

    dispatchHtmx("htmx:beforeSwap", detail);

    expect(detail.shouldSwap).toBe(wantSwap);
    expect(detail.isError).toBe(!wantSwap);
  });

  it("swaps only header-marked server errors into managed lazy sections", () => {
    document.body.innerHTML = `<section id="lazy" data-hx-lazy-load></section>`;
    const lazy = document.getElementById("lazy");

    const markedXhr = mockXhr({
      status: 500,
      responseText: `<section id="lazy" data-hx-lazy-load data-hx-lazy-error role="alert">Try again</section>`,
      headers: { "X-Lazy-Error": "1" },
    });
    dispatchHtmx("htmx:beforeRequest", { xhr: markedXhr, target: lazy, elt: lazy, requestConfig: {} });
    const markedDetail = { shouldSwap: false, isError: true, xhr: markedXhr };
    dispatchHtmx("htmx:beforeSwap", markedDetail);
    expect(markedDetail.shouldSwap).toBe(true);
    expect(markedDetail.isError).toBe(false);
    dispatchHtmx("htmx:afterRequest", { xhr: markedXhr, failed: false });

    const unmarkedXhr = mockXhr({
      status: 500,
      responseText: `<template data-hx-lazy-error-template></template>`,
    });
    dispatchHtmx("htmx:beforeRequest", { xhr: unmarkedXhr, target: lazy, elt: lazy, requestConfig: {} });
    const unmarkedDetail = { shouldSwap: false, isError: true, xhr: unmarkedXhr };
    dispatchHtmx("htmx:beforeSwap", unmarkedDetail);
    expect(unmarkedDetail.shouldSwap).toBe(false);
    expect(unmarkedDetail.isError).toBe(true);
    dispatchHtmx("htmx:afterRequest", { xhr: unmarkedXhr, failed: true });
  });

  it("cleans up busy state when swap completes before/without afterRequest", () => {
    const { region, target, indicator } = renderBusyFixture();
    const xhr = new XMLHttpRequest();

    dispatchHtmx("htmx:beforeRequest", { xhr, target, elt: target, requestConfig: {} });
    expect(region.getAttribute("aria-busy")).toBe("true");
    expect(document.documentElement.dataset.htmxBusy).toBe("true");

    dispatchHtmx("htmx:afterSwap", { xhr }, { target, bubbles: true });

    expect(target.getAttribute("aria-busy")).toBe("false");
    expect(region.getAttribute("aria-busy")).toBe("false");
    expect(document.documentElement.dataset.htmxBusy).toBe("false");
    expect(indicator.hidden).toBe(true);
  });

  it("clears mirrored and stale aria-busy from outerHTML replacement targets", () => {
    const targetMarkup = `<div id="target"><div data-busy-inline-indicator>Updating results...</div></div>`;
    const replacementMarkup = `<div id="target" aria-busy="true"><div data-busy-inline-indicator>Updating results...</div></div>`;

    const first = renderBusyFixture({ targetHtml: targetMarkup });
    const swapXhr = new XMLHttpRequest();
    dispatchHtmx("htmx:beforeRequest", { xhr: swapXhr, target: first.target, elt: first.target, requestConfig: {} });
    expect(first.target.getAttribute("aria-busy")).toBe("true");
    expect(first.region.getAttribute("aria-busy")).toBe("true");

    first.target.outerHTML = replacementMarkup;
    const swappedTarget = document.getElementById("target");
    dispatchHtmx("htmx:afterSwap", { xhr: swapXhr }, { target: swappedTarget, bubbles: true });
    expect(swappedTarget.getAttribute("aria-busy")).toBe("false");
    expect(first.region.getAttribute("aria-busy")).toBe("false");
    expect(document.documentElement.dataset.htmxBusy).toBe("false");

    const second = renderBusyFixture({ targetHtml: targetMarkup });
    const finalizeXhr = new XMLHttpRequest();
    dispatchHtmx("htmx:beforeRequest", { xhr: finalizeXhr, target: second.target, elt: second.target, requestConfig: {} });
    second.target.outerHTML = replacementMarkup;
    const liveReplacement = document.getElementById("target");
    expect(liveReplacement.getAttribute("aria-busy")).toBe("true");

    dispatchHtmx("htmx:afterRequest", { xhr: finalizeXhr, failed: false });
    expect(liveReplacement.getAttribute("aria-busy")).toBe("false");
    expect(document.documentElement.dataset.htmxBusy).toBe("false");
  });

  it("cleans up busy state when afterSwap targets a non-HTMLElement", () => {
    const { region, target, indicator } = renderBusyFixture();
    const xhr = new XMLHttpRequest();

    dispatchHtmx("htmx:beforeRequest", { xhr, target, elt: target, requestConfig: {} });
    expect(region.getAttribute("aria-busy")).toBe("true");
    expect(document.documentElement.dataset.htmxBusy).toBe("true");

    const svgTarget = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    document.body.appendChild(svgTarget);
    dispatchHtmx("htmx:afterSwap", { xhr }, { target: svgTarget, bubbles: true });

    expect(target.getAttribute("aria-busy")).toBe("false");
    expect(region.getAttribute("aria-busy")).toBe("false");
    expect(document.documentElement.dataset.htmxBusy).toBe("false");
    expect(indicator.hidden).toBe(true);
  });

  it("ignores cancelled beforeRequest events", () => {
    const { region, target, indicator } = renderBusyFixture();
    const xhr = new XMLHttpRequest();
    const cancelled = new CustomEvent("htmx:beforeRequest", {
      cancelable: true,
      detail: { xhr, target, elt: target, requestConfig: {} },
    });
    cancelled.preventDefault();

    document.dispatchEvent(cancelled);

    expect(target.getAttribute("aria-busy")).toBeNull();
    expect(region.getAttribute("aria-busy")).toBeNull();
    expect(document.documentElement.dataset.htmxBusy).toBe("false");
    expect(indicator.hidden).toBe(true);
    expect(indicator.getAttribute("aria-hidden")).toBe("true");
  });

  it("cleans up busy state on abort/error lifecycle events", () => {
    const { region, target, indicator } = renderBusyFixture();

    for (const eventName of [
      "htmx:sendAbort",
      "htmx:sendError",
      "htmx:timeout",
      "htmx:responseError",
      "htmx:onLoadError",
      "htmx:swapError",
    ]) {
      const xhr = new XMLHttpRequest();
      dispatchHtmx("htmx:beforeRequest", { xhr, target, elt: target, requestConfig: {} });
      expect(document.documentElement.dataset.htmxBusy).toBe("true");

      dispatchHtmx(eventName, { xhr });

      expect(target.getAttribute("aria-busy")).toBe("false");
      expect(region.getAttribute("aria-busy")).toBe("false");
      expect(document.documentElement.dataset.htmxBusy).toBe("false");
      expect(indicator.hidden).toBe(true);
      expect(indicator.getAttribute("aria-hidden")).toBe("true");
    }
  });

  it("keeps intentional aborts silent", () => {
    const listener = vi.fn();
    document.addEventListener("osspm:toast", listener);

    dispatchHtmx("htmx:sendAbort", { xhr: new XMLHttpRequest() });

    expect(listener).not.toHaveBeenCalled();
    document.removeEventListener("osspm:toast", listener);
  });

  it("reports status-0 network failures once and deduplicates repeated failure events", () => {
    const listener = vi.fn();
    document.addEventListener("osspm:toast", listener);
    const xhr = new XMLHttpRequest();

    dispatchHtmx("htmx:sendError", { xhr });
    dispatchHtmx("htmx:timeout", { xhr });

    expect(listener).toHaveBeenCalledTimes(1);
    expect(listener.mock.calls[0][0].detail.config).toMatchObject({
      category: "error",
      title: "Connection problem",
    });
    document.removeEventListener("osspm:toast", listener);
  });

  it("falls back to a generic failure toast only when the exact toast trigger is absent", () => {
    const listener = vi.fn();
    document.addEventListener("osspm:toast", listener);

    dispatchHtmx("htmx:responseError", {
      xhr: mockXhr({ status: 500, headers: { "HX-Trigger": `{"osspm:toast-debug":{}}` } }),
    });
    expect(listener).toHaveBeenCalledTimes(1);

    listener.mockClear();
    dispatchHtmx("htmx:responseError", {
      xhr: mockXhr({ status: 500, headers: { "HX-Trigger": `{"osspm:toast":{}}` } }),
    });
    expect(listener).not.toHaveBeenCalled();
    document.removeEventListener("osspm:toast", listener);
  });

  it("shows a failure toast for non-swapped 4xx responses while suppressing duplicates for swapped validation fragments", () => {
    const listener = vi.fn();
    document.addEventListener("osspm:toast", listener);

    const plain400 = mockXhr({ status: 400, responseText: "Bad Request", contentType: "text/plain; charset=utf-8" });
    const plainSwapDetail = { shouldSwap: false, isError: true, xhr: plain400 };
    dispatchHtmx("htmx:beforeSwap", plainSwapDetail);
    expect(plainSwapDetail.shouldSwap).toBe(false);
    dispatchHtmx("htmx:responseError", { xhr: plain400 });
    expect(listener).toHaveBeenCalledTimes(1);

    listener.mockClear();
    const swapped422 = mockXhr({ status: 422, responseText: `<div role="alert">Fix this field</div>` });
    const htmlSwapDetail = { shouldSwap: false, isError: true, xhr: swapped422 };
    dispatchHtmx("htmx:beforeSwap", htmlSwapDetail);
    expect(htmlSwapDetail.shouldSwap).toBe(true);
    dispatchHtmx("htmx:responseError", { xhr: swapped422 });
    expect(listener).not.toHaveBeenCalled();

    document.removeEventListener("osspm:toast", listener);
  });

  it("deduplicates managed lazy requests while one is pending", () => {
    document.body.innerHTML = `<section id="lazy" data-hx-lazy-load></section>`;
    const lazy = document.getElementById("lazy");
    const firstXhr = new XMLHttpRequest();

    dispatchHtmx("htmx:beforeRequest", { xhr: firstXhr, target: lazy, elt: lazy, requestConfig: {} });
    const duplicate = dispatchHtmx(
      "htmx:beforeRequest",
      { xhr: new XMLHttpRequest(), target: lazy, elt: lazy, requestConfig: {} },
      { cancelable: true },
    );

    expect(duplicate.defaultPrevented).toBe(true);
    dispatchHtmx("htmx:sendAbort", { xhr: firstXhr });
  });

  it("replaces a failed managed lazy request with an inline retry state", async () => {
    document.body.innerHTML = `
      <section id="lazy" data-hx-lazy-load>
        <p>Loading...</p>
        <template data-hx-lazy-error-template>
          <section id="lazy" data-hx-lazy-load data-hx-lazy-error role="alert">
            <p data-hx-lazy-error-description>Fallback error</p>
            <a href="/lazy" hx-get="/lazy" hx-target="closest section" hx-swap="outerHTML" data-hx-lazy-retry>Retry</a>
          </section>
        </template>
      </section>
    `;
    const lazy = document.getElementById("lazy");
    const process = vi.fn();
    window.htmx = { process };
    const xhr = new XMLHttpRequest();

    dispatchHtmx("htmx:beforeRequest", { xhr, target: lazy, elt: lazy, requestConfig: {} });
    dispatchHtmx("htmx:sendError", { xhr });
    await waitForAsyncWork();

    const failed = document.getElementById("lazy");
    expect(failed).not.toBe(lazy);
    expect(failed.hasAttribute("data-hx-lazy-error")).toBe(true);
    expect(failed.textContent).toContain("Open SSPM couldn't be reached");
    expect(failed.querySelector("[data-hx-lazy-retry]")).not.toBeNull();
    expect(process).toHaveBeenCalledWith(failed);
    delete window.htmx;
  });

  it("keeps the inline retry state when a retry times out", () => {
    document.body.innerHTML = `
      <section id="lazy" data-hx-lazy-load data-hx-lazy-error role="alert">
        <p data-hx-lazy-error-description>Previous error</p>
        <a id="retry" href="/lazy" data-hx-lazy-retry>Retry</a>
      </section>
    `;
    const lazy = document.getElementById("lazy");
    const retry = document.getElementById("retry");
    const xhr = new XMLHttpRequest();

    dispatchHtmx("htmx:beforeRequest", { xhr, target: lazy, elt: retry, requestConfig: {} });
    dispatchHtmx("htmx:timeout", { xhr });

    expect(document.getElementById("lazy")).toBe(lazy);
    expect(lazy.textContent).toContain("taking longer than expected");
    expect(lazy.querySelector("[data-hx-lazy-retry]")).not.toBeNull();

    const retryXhr = new XMLHttpRequest();
    const retryAgain = dispatchHtmx(
      "htmx:beforeRequest",
      { xhr: retryXhr, target: lazy, elt: retry, requestConfig: {} },
      { cancelable: true },
    );
    expect(retryAgain.defaultPrevented).toBe(false);
    dispatchHtmx("htmx:sendAbort", { xhr: retryXhr });
  });

  it("allows lazy sections to load after restoring a history snapshot captured mid-request", () => {
    document.body.innerHTML = `<section id="lazy" data-hx-lazy-load></section>`;
    const lazy = document.getElementById("lazy");
    const initialXhr = new XMLHttpRequest();

    dispatchHtmx("htmx:beforeRequest", { xhr: initialXhr, target: lazy, elt: lazy, requestConfig: {} });

    const snapshot = document.body.innerHTML;
    document.body.innerHTML = snapshot;

    const restored = document.getElementById("lazy");
    const restoredXhr = new XMLHttpRequest();
    const restoredRequest = dispatchHtmx(
      "htmx:beforeRequest",
      { xhr: restoredXhr, target: restored, elt: restored, requestConfig: {} },
      { cancelable: true },
    );

    expect(restoredRequest.defaultPrevented).toBe(false);
    dispatchHtmx("htmx:sendAbort", { xhr: initialXhr });
    dispatchHtmx("htmx:sendAbort", { xhr: restoredXhr });
  });

  it("applies main-content focus strategy after page-level swap", async () => {
    document.body.innerHTML = `
      <main id="main" data-main-content data-busy-region></main>
      <button id="trigger" type="button">Trigger</button>
    `;
    const main = document.getElementById("main");
    const xhr = new XMLHttpRequest();
    document.getElementById("trigger").focus();

    dispatchHtmx("htmx:beforeRequest", { xhr, target: document.body, elt: document.body, requestConfig: {} });
    dispatchHtmx("htmx:afterSwap", { xhr }, { target: document.body, bubbles: true });
    await waitForAsyncWork();

    expect(main.getAttribute("tabindex")).toBe("-1");
    expect(document.activeElement).toBe(main);
  });

  it("restores focus to matching element after fragment swap", async () => {
    document.body.innerHTML = `
      <main data-main-content data-busy-region>
        <section id="swap-target"><input id="old" name="query" type="text" /></section>
      </main>
    `;
    const target = document.getElementById("swap-target");
    const xhr = new XMLHttpRequest();
    document.getElementById("old").focus();

    dispatchHtmx("htmx:beforeRequest", { xhr, target, elt: target, requestConfig: {} });
    target.innerHTML = `<input id="new" name="query" type="text" />`;
    dispatchHtmx("htmx:afterSwap", { xhr }, { target, bubbles: true });
    await waitForAsyncWork();

    expect(document.activeElement).toBe(document.getElementById("new"));
  });

  it("restores focus to the selected saved query after its results swap", async () => {
    document.body.innerHTML = `
      <main data-main-content data-busy-region>
        <section id="identities-results">
          <nav aria-label="Saved queries">
            <a href="/identities?privileged=true" data-focus-key="saved-query:/identities?privileged=true">Privileged</a>
            <a id="selected" href="/identities?row_state=review" data-focus-key="saved-query:/identities?row_state=review">Review</a>
          </nav>
        </section>
      </main>
    `;
    const target = document.getElementById("identities-results");
    const selected = document.getElementById("selected");
    const xhr = new XMLHttpRequest();
    selected.focus();

    dispatchHtmx("htmx:beforeRequest", { xhr, target, elt: selected, requestConfig: {} });
    target.innerHTML = `
      <nav aria-label="Saved queries">
        <a href="/identities?privileged=true" data-focus-key="saved-query:/identities?privileged=true">Privileged</a>
        <a id="restored-selected" href="/identities?row_state=review" data-focus-key="saved-query:/identities?row_state=review">Review</a>
      </nav>
    `;
    dispatchHtmx("htmx:afterSwap", { xhr }, { target, bubbles: true });
    await waitForAsyncWork();

    expect(document.activeElement).toBe(document.getElementById("restored-selected"));
  });
});
