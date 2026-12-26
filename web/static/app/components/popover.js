/**
 * Popover component
 *
 * Click-toggle popover with Escape close and click-outside close.
 * Dispatches osspm:popover events for coordination between popovers.
 */
import { bindPopoverController, register } from "./registry.js";

const init = (el) => {
  const controller = bindPopoverController(el);
  return controller?.cleanup;
};

register("popover", ".popover", init);
