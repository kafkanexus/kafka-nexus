import { useCallback, useEffect, useState } from "react";

type Theme = "dark" | "light";
const KEY = "kafka-nexus.theme";

function initial(): Theme {
  try {
    const s = localStorage.getItem(KEY);

    if (s === "dark" || s === "light") return s;
  } catch {
    /* ignore */
  }

  return window.matchMedia?.("(prefers-color-scheme: light)").matches ? "light" : "dark";
}

/**
 * `manage=false` leaves the <html> class alone (the VS Code webview follows the editor's theme instead).
 */
export function useTheme(manage = true): [Theme, () => void] {
  const [theme, setTheme] = useState<Theme>(initial);

  useEffect(() => {
    if (!manage) return;

    document.documentElement.classList.toggle("dark", theme === "dark");

    try {
      localStorage.setItem(KEY, theme);
    } catch {
      /* ignore */
    }
  }, [theme, manage]);

  return [theme, useCallback(() => setTheme((t) => (t === "dark" ? "light" : "dark")), [])];
}
