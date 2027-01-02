import { lazy, startTransition, useEffect, useRef, useState, type ComponentType } from 'react';
import { keepPageAfter } from '../staleChunkReload';

/** The code of a page that is not in the main bundle, and the page itself. */
export interface PageCode<Props> {
  /** One promise serves every caller, so `Page` finds code that is there already and shows at once. */
  load: () => Promise<{ default: ComponentType<Props> }>;
  /** The next `load` tries again. */
  forget: () => void;
  Page: ComponentType<Props>;
}

export function pageCode<Props>(importPage: () => Promise<{ default: ComponentType<Props> }>): PageCode<Props> {
  let loading: Promise<{ default: ComponentType<Props> }> | undefined;
  const load = () => (loading ??= importPage());
  return { load, forget: () => { loading = undefined; }, Page: lazy(load) };
}

/**
 * Loads the code of a page while it is `wanted`, before the page opens. True
 * when the page can render: the code is there, or it did not load while the
 * page is open (`open`), and then the page says so.
 *
 * Code that does not load while another page is open changes nothing there, and
 * loads again when its own page opens.
 *
 * If `lazy` loaded the code itself, the first page would show the `Suspense`
 * fallback, and React keeps a fallback on screen for at least 300 ms.
 */
export function usePageCode<Props>(code: PageCode<Props>, { wanted, open }: { wanted: boolean; open: boolean }): boolean {
  const [settled, setSettled] = useState(false);
  const needed = useRef(false);
  useEffect(() => {
    needed.current = wanted && open;
    if (!wanted) return;
    const settle = () => startTransition(() => setSettled(true));
    code.load().then(settle, (error: unknown) => {
      if (needed.current) settle();
      else {
        keepPageAfter(error);
        code.forget();
      }
    });
  }, [code, wanted, open]);
  return settled;
}
