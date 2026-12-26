import { dispatchToastEvent } from "open-sspm-app/components/toast.js";

const boundCopyButtons = new WeakSet();

const copyText = async (text) => {
  if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
    await navigator.clipboard.writeText(text);
    return;
  }

  throw new Error("Clipboard API unavailable");
};

const copyLabel = (element) => {
  const label = (element.dataset.copyLabel || "").trim();
  if (label === "") {
    return "Value";
  }
  return label.replace(/^Copy\s+/i, "");
};

export const wireCopyButtons = (root = document) => {
  root.querySelectorAll("[data-copy-text]").forEach((element) => {
    if (!(element instanceof HTMLButtonElement)) return;
    if (boundCopyButtons.has(element)) return;

    element.addEventListener("click", async (event) => {
      event.preventDefault();

      const text = (element.dataset.copyText || "").trim();
      if (!text) return;

      const label = copyLabel(element);
      try {
        await copyText(text);
        dispatchToastEvent({ category: "success", title: "Copied to clipboard", description: label });
      } catch (_) {
        dispatchToastEvent({
          category: "error",
          title: "Copy failed",
          description: "Clipboard is unavailable in this browser.",
        });
      }
    });

    boundCopyButtons.add(element);
  });
};
