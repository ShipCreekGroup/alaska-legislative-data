// A bill's history: actions, amendments and votes in one list, with routine steps hidden at first.
import { For, Show, createSignal } from 'solid-js';
import { AmendmentDiff, JournalText } from '~/components/journal';
import { TallyText } from '~/components/site';
import { amendmentGist } from '~/lib/amendment';
import { date, offeredByShort } from '~/lib/format';
import { paths } from '~/lib/paths';
import { grouped, type TimelineEvent, type TimelineItem } from '~/lib/timeline';
import { cn } from '~/lib/utils';

const PLACE = { H: 'House', S: 'Senate', G: 'Governor', J: 'Joint session' } as const;

/** Where a link to the step that settled the bill's status goes. */
export const STATUS_STEP = 'status-step';

export function Timeline(props: { events: TimelineEvent[]; status?: TimelineEvent | null }) {
  const [all, setAll] = createSignal(false);
  const hidden = (e: TimelineEvent) => e.minor && e !== props.status;
  const minor = () => props.events.filter(hidden).length;
  const items = () => grouped(props.events.filter((e) => all() || !hidden(e)));
  const head = (i: TimelineItem) => ('group' in i ? i.group[0]! : i);
  return (
    <div class="max-w-4xl">
      <ol class="grid grid-cols-[minmax(0,1fr)]">
        <For each={items()}>
          {(item, i) => {
            const e = head(item);
            const before = () => (i() ? head(items()[i() - 1]!) : null);
            return (
              <li
                id={props.status && !('group' in item) && item === props.status ? STATUS_STEP : undefined}
                class="grid scroll-mt-24 grid-cols-[5rem_1rem_minmax(0,1fr)] gap-x-2 rounded-lg target:bg-muted target:outline-2 target:outline-link sm:grid-cols-[6.5rem_1rem_minmax(0,1fr)] sm:gap-x-3"
              >
                <div class="py-2 text-right text-xs whitespace-nowrap leading-5 text-muted-foreground">
                  <Show when={before()?.date !== e.date}>{date(e.date, 'short')}</Show>
                </div>
                <div class="relative" aria-hidden="true">
                  <span class="absolute inset-y-0 left-1/2 w-px bg-border" />
                  <span
                    class={cn(
                      'absolute top-3.5 left-1/2 size-2 -translate-x-1/2 rounded-full bg-muted-foreground/50 ring-4 ring-background',
                      !('group' in item) && e.tone === 'good' && 'bg-yea',
                      !('group' in item) && e.tone === 'bad' && 'bg-nay',
                    )}
                  />
                </div>
                <div class="min-w-0 py-2">
                  <Show when={before()?.place !== e.place}>
                    <div class="text-xs font-semibold text-muted-foreground">{PLACE[e.place]}</div>
                  </Show>
                  <Show when={'group' in item} fallback={<Event event={e} />}>
                    <Group events={(item as { group: TimelineEvent[] }).group} />
                  </Show>
                </div>
              </li>
            );
          }}
        </For>
      </ol>
      <Show when={minor()}>
        <button
          type="button"
          class="mt-2 cursor-pointer text-sm text-link hover:underline"
          onClick={() => setAll(!all())}
        >
          {all() ? 'Hide routine steps' : `Show ${minor()} routine steps (calendars, fiscal notes, cosponsors)`}
        </button>
      </Show>
    </div>
  );
}

function Event(props: { event: TimelineEvent }) {
  const e = () => props.event;
  return (
    <Show when={e().amendment} fallback={<Plain event={e()} />}>
      <AmendmentEvent event={e()} />
    </Show>
  );
}

function Plain(props: { event: TimelineEvent }) {
  const e = () => props.event;
  return (
    <div class={cn('text-sm leading-6', e().minor && 'text-muted-foreground')} title={e().record}>
      <span class={e().minor ? undefined : 'font-medium'}>{e().title}</span>
      <Show when={e().vote}>
        {(v) => (
          <>
            {' '}
            <a href={paths.vote(v().id)} class="whitespace-nowrap">
              <TallyText {...v()} />
              <span class="ml-1.5 text-xs">who voted how</span>
            </a>
          </>
        )}
      </Show>
      <Show when={e().detail}>
        <div class="text-muted-foreground">{e().detail}</div>
      </Show>
    </div>
  );
}

function AmendmentEvent(props: { event: TimelineEvent }) {
  // Built when first opened: a budget can have a hundred of these.
  const [opened, setOpened] = createSignal(false);
  const a = () => props.event.amendment!;
  const gist = () => amendmentGist(a().text);
  return (
    <details class="group/am text-sm leading-6" onToggle={(ev) => ev.currentTarget.open && setOpened(true)}>
      <summary class="cursor-pointer list-none [&::-webkit-details-marker]:hidden">
        <span class="font-medium">{props.event.title}</span>{' '}
        <Show when={props.event.vote}>
          {(v) => (
            <>
              <TallyText {...v()} />{' '}
            </>
          )}
        </Show>
        <span class="text-muted-foreground">by {offeredByShort(a().offeredBy)}</span>
        <span class="ml-1.5 text-xs text-link group-open/am:hidden">see changes</span>
        <Show when={gist()}>
          <div class="truncate text-muted-foreground group-open/am:hidden">{gist()}</div>
        </Show>
      </summary>
      <Show when={opened()}>
        <div class="grid gap-3 py-2">
          <Show when={a().text} fallback={<p class="text-muted-foreground">The Journal doesn’t print its text.</p>}>
            <Show when={props.event.title.includes('(as amended)')}>
              <p class="text-muted-foreground">Shown as first offered, before it was amended.</p>
            </Show>
            <AmendmentDiff text={a().text!} placed={a().placed} />
          </Show>
          <div class="flex flex-wrap items-start gap-x-5 gap-y-2">
            <Show when={props.event.vote}>{(v) => <a href={paths.vote(v().id)}>Who voted how</a>}</Show>
            <Show when={a().text}>
              <details class="basis-full">
                <summary class="cursor-pointer text-muted-foreground">Original text</summary>
                <div class="pt-2">
                  <JournalText text={a().text!} url={a().journalUrl} />
                </div>
              </details>
            </Show>
          </div>
        </div>
      </Show>
    </details>
  );
}

function Group(props: { events: TimelineEvent[] }) {
  const unsettled = () =>
    props.events.filter((e) => !/(adopted|failed|withdrawn|tabled|out of order)$/.test(e.title)).length;
  const count = (w: string) => props.events.filter((e) => e.title.endsWith(w)).length;
  const summary = () =>
    ['adopted', 'failed', 'withdrawn', 'tabled', 'out of order']
      .map((w) => [w, count(w)] as const)
      .filter(([, n]) => n)
      .map(([w, n]) => `${n} ${w}`)
      .concat(unsettled() ? `${unsettled()} with no result recorded` : [])
      .join(', ');
  return (
    <details class="text-sm leading-6" open={props.events.length <= 8}>
      <summary class="cursor-pointer">
        <span class="font-medium">{props.events.length} amendments</span>{' '}
        <span class="text-muted-foreground">{summary()}</span>
      </summary>
      <ul class="mt-1 grid grid-cols-[minmax(0,1fr)] gap-2 border-l pl-4">
        <For each={props.events}>
          {(e) => (
            <li>
              <Event event={e} />
            </li>
          )}
        </For>
      </ul>
    </details>
  );
}
