import { HeadContent, Outlet, Scripts, createRootRoute, useMatches, useRouter } from '@tanstack/solid-router';
import { HydrationScript } from 'solid-js/web';
import { Show, Suspense, onCleanup, onMount, type JSX } from 'solid-js';
import appCss from '~/styles.css?url';
import { NotFoundPage, SiteFooter, SiteHeader } from '~/components/site';
import { StaleNotice } from '~/components/freshness';
import { fetchMeta } from '~/server/fns';
import { SITE_NAME } from '~/lib/format';

export const Route = createRootRoute({
  head: () => ({
    meta: [
      { charSet: 'utf-8' },
      { name: 'viewport', content: 'width=device-width, initial-scale=1' },
      { name: 'theme-color', content: '#0f2a4a' },
    ],
    links: [
      { rel: 'stylesheet', href: appCss },
      { rel: 'preconnect', href: 'https://fonts.googleapis.com' },
      {
        rel: 'stylesheet',
        href: 'https://fonts.googleapis.com/css2?family=Archivo:wght@600;700;800&family=Public+Sans:ital,wght@0,400;0,500;0,600;1,400&family=JetBrains+Mono:wght@400;500&display=swap',
      },
      { rel: 'alternate', type: 'text/plain', href: '/llms.txt', title: `${SITE_NAME} for language models` },
      { rel: 'sitemap', type: 'application/xml', href: '/sitemap.xml' },
    ],
  }),
  // Every page shows how current the data is.
  loader: () => fetchMeta(),
  shellComponent: RootDocument,
  component: RootComponent,
  notFoundComponent: NotFoundPage,
});

/**
 * Tables are rendered as plain HTML links (see components/lists.tsx). This turns a click on any
 * same-site link into client-side navigation, as <Link> would.
 */
function RootComponent() {
  const router = useRouter();
  onMount(() => {
    const onClick = (e: MouseEvent) => {
      if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
      const a = (e.target as Element | null)?.closest?.('a');
      if (!a || a.target || a.hasAttribute('download') || a.origin !== location.origin) return;
      const href = a.getAttribute('href') ?? '';
      if (!href.startsWith('/') || /\.(json|xml|txt|md)(\?|$)/.test(a.pathname)) return;
      e.preventDefault();
      void router.navigate({ href });
    };
    document.addEventListener('click', onClick);
    onCleanup(() => document.removeEventListener('click', onClick));
  });
  return <Outlet />;
}

/**
 * The legislatures a page shows, read from its loader data: records and lists have `legislature`,
 * the home page a `summary`, a legislature's page `number` and `counts`, and a person `terms`.
 */
function pageLegislatures(data: unknown): number[] {
  if (!data || typeof data !== 'object') return [];
  const d = data as Record<string, unknown>;
  if (typeof d.legislature === 'number') return [d.legislature];
  if (d.summary && typeof d.summary === 'object') return [(d.summary as { number: number }).number];
  if (typeof d.number === 'number' && 'counts' in d) return [d.number];
  if (Array.isArray(d.terms)) return (d.terms as { legislature: number }[]).map((t) => t.legislature);
  return [];
}

/**
 * A legislature is in session, or still finishing its bills, if anything happened in the 30 days
 * before it was last checked. Bill status changes go on for months after the last floor vote, as
 * the governor signs or vetoes bills. Counting back from the last check rather than from today
 * keeps a session active when the nightly update has stopped.
 */
function isActive(lastActivity: string | null, checked: string): boolean {
  if (!lastActivity) return false;
  return new Date(checked).getTime() - new Date(lastActivity + 'T00:00:00Z').getTime() <= 30 * 24 * 60 * 60 * 1000;
}

function RootDocument(props: { children: JSX.Element }) {
  const meta = Route.useLoaderData();
  const matches = useMatches();
  /**
   * When the current legislature was last checked, on pages that show it, while it is active. Older
   * legislatures' records no longer change, and between sessions neither do the current one's, so
   * a missed nightly update can only leave a page out of date during a session.
   */
  const currentChecked = () => {
    const m = meta();
    const current = m?.legislatures[0];
    if (!current || !pageLegislatures(matches().at(-1)?.loaderData).includes(current.number)) return undefined;
    const checked = current.checked ?? m.fetched;
    return isActive(current.lastActivity, checked) ? checked : undefined;
  };
  return (
    <html lang="en">
      <head>
        <HydrationScript />
      </head>
      <body>
        <HeadContent />
        <a href="#content" class="sr-only focus:not-sr-only">
          Skip to content
        </a>
        <SiteHeader />
        <Show when={currentChecked()}>{(checked) => <StaleNotice checked={checked()} />}</Show>
        <div id="content">
          <Suspense>{props.children}</Suspense>
        </div>
        <SiteFooter meta={meta()} />
        <Scripts />
      </body>
    </html>
  );
}
