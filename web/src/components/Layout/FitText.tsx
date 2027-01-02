import { useLayoutEffect, useRef } from 'react';

/**
 * One line of text in the largest font size that fits the box, from `max`
 * down to `min` pixels. A text that is too long for `min` ends in "…", and
 * its tooltip has the full text.
 *
 * The caller gives the box its width and a fixed line height: both must not
 * depend on the font size.
 */
export function FitText({ text, max, min, className }: {
  text: string;
  max: number;
  min: number;
  className: string;
}) {
  const ref = useRef<HTMLSpanElement>(null);

  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    const fit = () => {
      el.style.fontSize = `${max}px`;
      if (el.scrollWidth <= el.clientWidth) return;
      // One pixel of slack: both widths are rounded.
      const size = max * (el.clientWidth - 1) / el.scrollWidth;
      el.style.fontSize = `${Math.max(min, Math.floor(size * 10) / 10)}px`;
    };
    fit();
    const observer = typeof ResizeObserver === 'undefined' ? null : new ResizeObserver(fit);
    observer?.observe(el);
    let mounted = true;
    // The web font can load after the first measurement.
    void document.fonts?.ready.then(() => { if (mounted) fit(); });
    return () => {
      mounted = false;
      observer?.disconnect();
    };
  }, [text, max, min]);

  return <span ref={ref} title={text} className={`block truncate ${className}`}>{text}</span>;
}
