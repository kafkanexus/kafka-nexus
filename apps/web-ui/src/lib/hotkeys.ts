import { useEffect, useRef } from "react";

const isTyping = (t: EventTarget | null) => {
  const el = t as HTMLElement | null;

  return (
    !!el &&
    (el.tagName === "INPUT" || el.tagName === "TEXTAREA" || el.tagName === "SELECT" || el.isContentEditable)
  );
};

/**
 * Single-key (or `key` then `chord`) shortcuts that never fire while typing in a field or with
 * modifier keys held. Chords time out after 1s.
 */
export function useHotkey(key: string, handler: () => void, opts: { chord?: string } = {}) {
  const h = useRef(handler);

  h.current = handler;
  useEffect(() => {
    let armedAt = 0;

    const onKey = (e: KeyboardEvent) => {
      if (e.ctrlKey || e.metaKey || e.altKey || isTyping(e.target)) return;

      if (opts.chord) {
        if (e.key === key) {
          armedAt = Date.now();

          return;
        }

        if (e.key === opts.chord && Date.now() - armedAt < 1000) {
          armedAt = 0;
          e.preventDefault();
          h.current();
        }

        return;
      }

      if (e.key === key) {
        e.preventDefault();
        h.current();
      }
    };

    window.addEventListener("keydown", onKey);

    return () => window.removeEventListener("keydown", onKey);
  }, [key, opts.chord]);
}
