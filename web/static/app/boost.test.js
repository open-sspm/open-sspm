import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { bindBoostScopeOnce } from "open-sspm-app/boost.js";

const fireClick = (target, opts = {}) => {
  const event = new MouseEvent("click", {
    bubbles: true,
    cancelable: true,
    button: 0,
    ...opts,
  });
  target.dispatchEvent(event);
  return event;
};

const preventNavigation = (event) => {
  event.preventDefault();
};

describe("boost link scope", () => {
  beforeEach(() => {
    document.documentElement.dataset.openSspmAppBoostBound = "";
    document.body.innerHTML = "";
    document.addEventListener("click", preventNavigation);
    bindBoostScopeOnce();
  });

  afterEach(() => {
    document.removeEventListener("click", preventNavigation);
    delete document.documentElement.dataset.openSspmAppBoostBound;
  });

  it("decorates a plain same-origin link with #main boost attributes", () => {
    document.body.innerHTML = `<a id="link" href="/identities">Identities</a>`;
    const link = document.getElementById("link");

    fireClick(link);

    expect(link.getAttribute("hx-target")).toBe("#main");
    expect(link.getAttribute("hx-select")).toBe("#main");
    expect(link.getAttribute("hx-swap")).toBe("outerHTML show:window:top transition:true");
  });

  it.each([
    ["existing hx-target", `<a id="link" href="/x" hx-get="/x" hx-target="#panel">x</a>`, {}, "#panel", null],
    ["existing hx-select", `<a id="link" href="/x" hx-select="#panel">x</a>`, {}, null, "#panel"],
    ["hx-boost=false", `<a id="link" href="/foo" hx-boost="false">foo</a>`, {}, null, null],
    ["target=_blank", `<a id="link" href="/foo" target="_blank">blank</a>`, {}, null, null],
    ["download attribute", `<a id="link" href="/foo" download>dl</a>`, {}, null, null],
    ["modifier key click", `<a id="link" href="/foo">foo</a>`, { metaKey: true }, null, null],
  ])("does not decorate links opted out via %s", (_label, html, clickOpts, wantTarget, wantSelect) => {
    document.body.innerHTML = html;
    const link = document.getElementById("link");

    fireClick(link, clickOpts);

    expect(link.getAttribute("hx-target")).toBe(wantTarget);
    expect(link.getAttribute("hx-select")).toBe(wantSelect);
    expect(link.getAttribute("hx-swap")).toBe(null);
  });

  it.each(["#section", "mailto:a@b.c", "data:text/html,hello", "vbscript:msgbox(1)", "https://other.example.com/foo"])(
    "does not decorate non-navigable or external link %s",
    (href) => {
      document.body.innerHTML = `<a id="link" href="${href}">link</a>`;
      const link = document.getElementById("link");

      fireClick(link);

      expect(link.getAttribute("hx-target")).toBe(null);
      expect(link.getAttribute("hx-select")).toBe(null);
    },
  );

  it("decorates links when clicking a descendant element via event delegation", () => {
    document.body.innerHTML = `
      <div>
        <span id="outside">outside</span>
        <a id="link" href="/nested"><span id="inner">nested</span></a>
      </div>
    `;
    const link = document.getElementById("link");

    fireClick(document.getElementById("outside"));
    expect(link.getAttribute("hx-target")).toBe(null);

    fireClick(document.getElementById("inner"));
    expect(link.getAttribute("hx-target")).toBe("#main");
    expect(link.getAttribute("hx-select")).toBe("#main");
  });
});
