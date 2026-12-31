import { Link, useNavigate } from '@tanstack/solid-router';
import { For, Show, createSignal, type JSX } from 'solid-js';
import { Badge } from '~/components/ui/badge';
import { Button, buttonVariants } from '~/components/ui/button';
import { Input } from '~/components/ui/input';
import { CHOICE, fmt, partyName } from '~/lib/format';
import type { Crumb } from '~/lib/seo';
import type { Choice, Freshness, Meta, Tally } from '~/lib/types';
import { DataFreshness, RecordFreshness } from '~/components/freshness';
import { cn } from '~/lib/utils';

export function SiteHeader() {
  const nav = [
    ['/legislatures', 'Legislatures'],
    ['/bills', 'Bills'],
    ['/votes', 'Votes'],
    ['/legislators', 'Legislators'],
    ['/ask', 'Ask AI'],
    ['/developers', 'Data & API'],
  ] as const;
  return (
    <header class="bg-[oklch(0.25_0.07_255)] text-white">
      <div class="mx-auto flex max-w-6xl flex-wrap items-center gap-x-6 gap-y-2 px-4 py-3">
        <Link to="/" class="font-display text-lg font-extrabold text-white no-underline">
          Alaska Legislative <span class="text-gold">Data</span>
        </Link>
        <nav class="flex flex-wrap gap-1 text-sm" aria-label="Main">
          <For each={nav}>
            {([to, label]) => (
              <Link
                to={to}
                class="rounded-md px-2.5 py-1.5 font-medium text-white/80 no-underline hover:bg-white/10 hover:text-white"
                activeProps={{ class: 'bg-white/10 text-white' }}
              >
                {label}
              </Link>
            )}
          </For>
        </nav>
      </div>
    </header>
  );
}

export function SiteFooter(props: { meta?: Meta }) {
  return (
    <footer class="mt-16 border-t">
      <div class="mx-auto flex max-w-6xl flex-wrap justify-between gap-3 px-4 py-6 text-sm text-muted-foreground">
        <span>
          Data from the Alaska State Legislature, cleaned and published nightly by Ship Creek Group, Anchorage. MIT
          license.
          <Show when={props.meta}>
            {(m) => (
              <>
                {' '}
                <DataFreshness meta={m()} />
              </>
            )}
          </Show>
        </span>
        <span class="flex gap-4">
          <a href="https://github.com/ShipCreekGroup/alaska-legislative-data">GitHub</a>
          <a href="https://github.com/ShipCreekGroup/alaska-legislative-data/issues">Report a problem</a>
          <a href="/llms.txt">llms.txt</a>
        </span>
      </div>
    </footer>
  );
}

export function Container(props: { children: JSX.Element; class?: string }) {
  return <main class={cn('mx-auto max-w-6xl px-4 py-8', props.class)}>{props.children}</main>;
}

export function Breadcrumbs(props: { crumbs: Crumb[] }) {
  return (
    <nav aria-label="Breadcrumb" class="mb-3 text-sm text-muted-foreground">
      <ol class="flex flex-wrap items-center gap-1.5">
        <For each={props.crumbs}>
          {(c, i) => (
            <li class="flex items-center gap-1.5">
              <Show when={i() > 0}>
                <span aria-hidden="true">/</span>
              </Show>
              <Show
                when={i() < props.crumbs.length - 1}
                fallback={
                  <span aria-current="page" class="text-foreground">
                    {c.name}
                  </span>
                }
              >
                <a href={c.path} class="text-muted-foreground hover:text-foreground">
                  {c.name}
                </a>
              </Show>
            </li>
          )}
        </For>
      </ol>
    </nav>
  );
}

export function PageTitle(props: { eyebrow?: JSX.Element; title: JSX.Element; children?: JSX.Element }) {
  return (
    <div class="mb-6 grid gap-2">
      <Show when={props.eyebrow}>
        <div class="text-sm text-muted-foreground">{props.eyebrow}</div>
      </Show>
      <h1 class="text-3xl leading-tight font-extrabold">{props.title}</h1>
      <Show when={props.children}>
        <div class="max-w-3xl text-[15px] leading-relaxed text-muted-foreground">{props.children}</div>
      </Show>
    </div>
  );
}

/** Where a record comes from and how current it is, for the few who need it. */
export function RecordFoot(props: { record: Freshness; children?: JSX.Element }) {
  return (
    <footer class="mt-10 flex flex-wrap items-center gap-x-5 gap-y-2 border-t pt-4 text-sm text-muted-foreground">
      {props.children}
      <CopyLinkButton />
      <Show when={props.record.changed}>
        <RecordFreshness record={props.record} />
      </Show>
    </footer>
  );
}

/** Long text cut to a few lines until asked for. All of it is in the page for search engines. */
export function Clamp(props: { long: boolean; lines?: 3 | 6; children: JSX.Element; class?: string }) {
  const [open, setOpen] = createSignal(false);
  return (
    <div>
      <div class={cn(props.class, props.long && !open() && (props.lines === 3 ? 'line-clamp-3' : 'line-clamp-6'))}>
        {props.children}
      </div>
      <Show when={props.long}>
        <button
          type="button"
          class="mt-1 cursor-pointer text-sm text-link hover:underline"
          aria-expanded={open()}
          onClick={() => setOpen(!open())}
        >
          {open() ? 'Show less' : 'Show all'}
        </button>
      </Show>
    </div>
  );
}

/** Copies the current page's address, without any search or filter parameters. */
export function CopyLinkButton() {
  const [copied, setCopied] = createSignal(false);
  return (
    <Button
      variant="outline"
      size="sm"
      class="shrink-0"
      onClick={async () => {
        await navigator.clipboard.writeText(location.origin + location.pathname).catch(() => {});
        setCopied(true);
        setTimeout(() => setCopied(false), 1500);
      }}
    >
      {copied() ? 'Copied' : 'Copy link'}
    </Button>
  );
}

export function Section(props: { title: string; id?: string; aside?: JSX.Element; children: JSX.Element }) {
  return (
    <section class="mt-8 grid gap-3" id={props.id}>
      <div class="flex flex-wrap items-end justify-between gap-2">
        <h2 class="text-xl font-bold">{props.title}</h2>
        {props.aside}
      </div>
      {props.children}
    </section>
  );
}

export function ChoiceBadge(props: { choice: Choice }) {
  return (
    <Badge
      variant={props.choice === 'Y' ? 'yea' : props.choice === 'N' ? 'nay' : 'secondary'}
      title={CHOICE[props.choice]}
    >
      {CHOICE[props.choice]}
    </Badge>
  );
}

export function PartyBadge(props: { party: string | null | undefined }) {
  return (
    <span
      class="inline-flex size-6 items-center justify-center rounded-md bg-muted text-xs font-bold"
      title={partyName(props.party)}
    >
      {props.party ?? '?'}
    </span>
  );
}

export function TallyBar(props: Tally & { class?: string }) {
  const total = () => Math.max(1, props.y + props.n + props.e + props.a);
  return (
    <div
      class={cn('flex h-2 w-full overflow-hidden rounded-full bg-muted', props.class)}
      role="img"
      aria-label={`${props.y} yea, ${props.n} nay, ${props.e + props.a} absent or excused`}
    >
      <div class="bg-yea" style={{ width: `${(props.y / total()) * 100}%` }} />
      <div class="bg-nay" style={{ width: `${(props.n / total()) * 100}%` }} />
    </div>
  );
}

export function TallyText(props: Tally) {
  return (
    <span class="whitespace-nowrap tabular-nums">
      <span class="font-semibold text-yea">{props.y}</span>
      <span class="text-muted-foreground">–</span>
      <span class="font-semibold text-nay">{props.n}</span>
    </span>
  );
}

export function Stat(props: { label: string; value: JSX.Element }) {
  return (
    <div class="grid gap-0.5">
      <div class="font-display text-2xl font-extrabold tabular-nums">{props.value}</div>
      <div class="text-xs text-muted-foreground">{props.label}</div>
    </div>
  );
}

/** Plain links (not client-only buttons) so crawlers can follow every page of a list. */
export function Pager(props: {
  page: number;
  pages: number;
  total: number;
  href: (page: number) => string;
  noun: string;
}) {
  return (
    <Show when={props.total > 0}>
      <div class="mt-3 flex flex-wrap items-center justify-between gap-3 text-sm text-muted-foreground">
        <span>
          {fmt(props.total)} {props.noun}
          <Show when={props.pages > 1}>
            {' '}
            · page {props.page} of {props.pages}
          </Show>
        </span>
        <Show when={props.pages > 1}>
          <span class="flex gap-2">
            <Show when={props.page > 1}>
              <a
                class={buttonVariants({ variant: 'outline', size: 'sm' })}
                href={props.href(props.page - 1)}
                rel="prev"
              >
                ← Previous
              </a>
            </Show>
            <Show when={props.page < props.pages}>
              <a
                class={buttonVariants({ variant: 'outline', size: 'sm' })}
                href={props.href(props.page + 1)}
                rel="next"
              >
                Next →
              </a>
            </Show>
          </span>
        </Show>
      </div>
    </Show>
  );
}

/** A GET form, so search works without JavaScript and results have their own URL. */
export function SearchBox(props: {
  q?: string;
  placeholder: string;
  hidden?: Record<string, string | number | undefined>;
  children?: JSX.Element;
}) {
  const navigate = useNavigate();
  return (
    <form
      method="get"
      class="flex flex-wrap items-center gap-2"
      onSubmit={(e) => {
        e.preventDefault();
        const fd = new FormData(e.currentTarget);
        const search: Record<string, string> = {};
        fd.forEach((v, k) => {
          if (String(v)) search[k] = String(v);
        });
        navigate({ to: '.', search: search as never });
      }}
    >
      <For each={Object.entries(props.hidden ?? {}).filter(([, v]) => v !== undefined)}>
        {([k, v]) => <input type="hidden" name={k} value={String(v)} />}
      </For>
      <Input
        name="q"
        type="search"
        value={props.q ?? ''}
        placeholder={props.placeholder}
        class="w-64"
        aria-label={props.placeholder}
      />
      {props.children}
      <button type="submit" class={buttonVariants({ variant: 'secondary', size: 'default' })}>
        Search
      </button>
    </form>
  );
}

export function NotFoundPage() {
  return (
    <Container>
      <PageTitle title="Page not found">
        This page doesn't exist. The link may be mistyped, or the record may have been removed by the Legislature.
      </PageTitle>
      <a href="/">Go to the home page</a>
    </Container>
  );
}
