import { renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";
import { useTheme } from "../src/lib/theme";

describe("useTheme", () => {
  beforeEach(() => {
    localStorage.clear();
    document.documentElement.className = "";
  });

  it("applies the stored/system theme to <html> by default", () => {
    localStorage.setItem("kafka-nexus.theme", "dark");
    renderHook(() => useTheme());
    expect(document.documentElement.classList.contains("dark")).toBe(true);
  });

  it("leaves <html> alone when not managing the theme (VS Code webview follows the editor)", () => {
    localStorage.setItem("kafka-nexus.theme", "light");
    document.documentElement.classList.add("dark"); // set by the webview's editor-theme sync
    renderHook(() => useTheme(false));
    expect(document.documentElement.classList.contains("dark")).toBe(true);
  });
});
