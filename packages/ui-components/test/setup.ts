import "@testing-library/jest-dom/vitest";
import { cleanup } from "@testing-library/react";
import { afterEach } from "vitest";

afterEach(() => cleanup());

// jsdom has no layout; give elements a viewport so the virtualized list renders a window of rows. @tanstack/virtual-core
// reads the container size from offset* in some releases and from client* in others (3.19 switched), so fake both.
Object.defineProperty(HTMLElement.prototype, "offsetHeight", { configurable: true, value: 400 });
Object.defineProperty(HTMLElement.prototype, "offsetWidth", { configurable: true, value: 800 });
Object.defineProperty(HTMLElement.prototype, "clientHeight", { configurable: true, value: 400 });
Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, value: 800 });
HTMLElement.prototype.getBoundingClientRect = function () {
  return {
    width: 800,
    height: 400,
    top: 0,
    left: 0,
    right: 800,
    bottom: 400,
    x: 0,
    y: 0,
    toJSON: () => ({}),
  };
};

globalThis.ResizeObserver ??= class {
  observe() {}
  unobserve() {}
  disconnect() {}
};
