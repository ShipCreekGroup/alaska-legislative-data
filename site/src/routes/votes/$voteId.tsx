import { Link, createFileRoute } from '@tanstack/solid-router';
import { For, Show, createSignal } from 'solid-js';
import {
  Breadcrumbs,
  Clamp,
  Container,
  PageTitle,
  PartyBadge,
  RecordFoot,
  Section,
  TallyBar,
  TallyText,
} from '~/components/site';
import { AmendmentDiff, Fold, JournalText } from '~/components/journal';
import { fetchVote } from '~/server/fns';
import {
  CHOICE,
  SITE_URL,
  billTitle,
  chamberName,
  clip,
  date,
  legName,
  offeredByShort,
  officialTitle,
  partyName,
  partyPlural,
  voteKind,
  voteMotion,
  voteVersion,
} from '~/lib/format';
import { byParty, voteSummary as summary } from '~/lib/summaries';
import { explain, findVoters, journalStory, resultWord, total, votePassed } from '~/lib/votes';
import { seo } from '~/lib/seo';
import type { Choice, Vote } from '~/lib/types';
import { href } from '~/lib/search';

const crumbsFor = (v: Vote) => [
  { name: 'Home', path: '/' },
  { name: legName(v.legislature), path: `/legislatures/${v.legislature}` },
  v.billId
    ? { name: v.billNumber!, path: `/bills/${encodeURIComponent(v.billId)}` }
    : { name: 'Votes', path: href('/votes', { legislature: v.legislature }) },
  { name: `${chamberName(v.chamber)} vote ${v.number}`, path: `/votes/${encodeURIComponent(v.id)}` },
];

export const Route = createFileRoute('/votes/$voteId')({
  loader: ({ params }) => fetchVote({ data: { id: params.voteId } }),
  head: ({ loaderData: v }) => {
    if (!v) return {};
    return seo({
      title: `${chamberName(v.chamber)} vote on ${v.billNumber ?? voteMotion(v.title)}, ${date(v.date, 'short')}: ${v.y}–${v.n}`,
      description: clip(summary(v)),
      path: `/votes/${encodeURIComponent(v.id)}`,
      crumbs: crumbsFor(v),
      record: true,
      modified: v.changed ?? v.trackedSince,
      jsonLd: {
        '@type': 'WebPage',
        name: `Alaska ${chamberName(v.chamber)} roll-call vote ${v.number}, ${legName(v.legislature)}`,
        datePublished: v.date ?? undefined,
        about: v.billId
          ? {
              '@type': 'Legislation',
              name: `${v.billNumber}: ${v.billTitle ?? ''}`,
              url: `${SITE_URL}/bills/${encodeURIComponent(v.billId)}`,
            }
          : undefined,
      },
    });
  },
  component: VotePage,
});

const ORDER: Choice[] = ['Y', 'N', 'E', 'A'];

function VotePage() {
  const v = Route.useLoaderData();
  const group = (c: Choice) => v().choices.filter((x) => x.choice === c);
  const [find, setFind] = createSignal('');
  const shown = (c: Choice) => findVoters(group(c), find(), partyName);
  const kind = () => voteKind(v().title);
  const passed = () => votePassed(v());
  const story = () => journalStory(v().journalText ?? '', v().title);
  return (
    <Container>
      <Breadcrumbs crumbs={crumbsFor(v()).slice(1)} />
      <PageTitle
        title={heading(v())}
        eyebrow={`${v().joint ? `Joint session, ${chamberName(v().chamber)}` : chamberName(v().chamber)} vote · ${date(v().date)}`}
      />
      <div class="grid max-w-3xl gap-3">
        <div class="flex flex-wrap items-baseline gap-x-3 font-display text-xl font-bold tabular-nums">
          <Show when={resultWord(v())}>{(w) => <span class={passed() ? 'text-yea' : 'text-nay'}>{w()}</span>}</Show>
          <span>
            {total(v()).y}–{total(v()).n}
          </span>
          <Show when={v().e + v().a}>
            <span class="text-sm font-normal text-muted-foreground">{v().e + v().a} absent or excused</span>
          </Show>
        </div>
        <TallyBar {...v()} {...total(v())} class="h-3" />
        <p class="flex flex-wrap gap-x-5 gap-y-1 text-sm">
          <Show when={v().joint}>
            <span class="text-muted-foreground">{chamberName(v().chamber)} only:</span>
          </Show>
          <For each={byParty(v())}>
            {([p, r]) => (
              <span>
                {partyPlural(p === '?' ? null : p)} <TallyText y={r.Y} n={r.N} e={r.E} a={r.A} />
              </span>
            )}
          </For>
        </p>
        <Show when={v().joint}>
          {(j) => (
            <p class="text-sm">
              {chamberName(v().chamber)} {v().y}–{v().n},{' '}
              <Link to="/votes/$voteId" params={{ voteId: j().id }}>
                {chamberName(j().chamber)} {j().y}–{j().n}
              </Link>
            </p>
          )}
        </Show>
        <Show when={explain(v())}>{(t) => <p class="text-sm text-muted-foreground">{t()}</p>}</Show>
        <Show when={v().description}>
          <p class="text-sm">{v().description}</p>
        </Show>
      </div>

      <Show when={v().amended?.text}>
        <Section title={kind() === 'amendment' ? 'What it would change' : 'The amendment in question'}>
          <p class="-mt-2 text-sm text-muted-foreground">Offered by {offeredByShort(v().amended!.offeredBy)}</p>
          <Show when={/as amended/i.test(v().title ?? '')}>
            <p class="mb-2 text-sm text-muted-foreground">
              Shown as first offered, before it was amended. The{' '}
              <Link to="/bills/$billId" params={{ billId: v().billId! }}>
                bill’s history
              </Link>{' '}
              has the changes.
            </p>
          </Show>
          <AmendmentDiff text={v().amended!.text!} placed={v().amended!.placed} />
          <details class="mt-3 text-sm">
            <summary class="cursor-pointer text-muted-foreground">Original text</summary>
            <div class="pt-2">
              <JournalText text={v().amended!.text!} />
            </div>
          </details>
        </Section>
      </Show>

      <Show when={kind() === 'other' && !v().amended?.text && story().length}>
        <Section title="What happened">
          <div class="grid max-w-3xl gap-2 text-[15px] leading-relaxed">
            <For each={story().slice(-6)}>{(p) => <p>{p}</p>}</For>
          </div>
        </Section>
      </Show>

      <Show when={v().billId}>
        <Section title="The bill">
          <div class="grid max-w-3xl gap-2 text-[15px] leading-relaxed">
            <p>
              <Link to="/bills/$billId" params={{ billId: v().billId! }} class="font-medium">
                {v().billNumber}
              </Link>{' '}
              {billTitle(v().billTitle)}
            </p>
            <Show when={v().version}>
              {(ver) => (
                <>
                  <Clamp long={ver().title.length > 280} lines={3} class="text-sm text-muted-foreground">
                    {officialTitle(ver().title)}
                  </Clamp>
                  <p class="text-sm">
                    <Link to="/bill-versions/$versionId" params={{ versionId: ver().id }}>
                      Read the text voted on
                    </Link>
                    <Show when={ver().name !== voteVersion(v().title)}>
                      <span class="text-muted-foreground"> (before floor amendments)</span>
                    </Show>
                  </p>
                </>
              )}
            </Show>
          </div>
        </Section>
      </Show>

      <Section title={v().joint ? `Who voted how in the ${chamberName(v().chamber)}` : 'Who voted how'}>
        <input
          type="search"
          value={find()}
          onInput={(e) => setFind(e.currentTarget.value)}
          placeholder="Find a legislator, district or party"
          aria-label="Find a legislator, district or party"
          class="mb-4 h-10 w-full max-w-sm rounded-lg border bg-card px-3 text-base sm:text-sm"
        />
        <p class="sr-only" role="status">
          {find().trim() ? `${ORDER.flatMap(shown).length} found` : ''}
        </p>
        <Show when={!ORDER.some((c) => shown(c).length)}>
          <p class="text-muted-foreground">
            No one in the {chamberName(v().chamber)} matches “{find().trim()}”.
            <Show when={v().joint}> The other chamber’s votes are on their own page, linked above.</Show>
          </p>
        </Show>
        <div class="grid gap-4 md:grid-cols-2">
          <For each={ORDER.filter((c) => shown(c).length)}>
            {(c) => (
              <div class="rounded-xl border bg-card p-4">
                <h3
                  class={`mb-2 font-bold ${c === 'Y' ? 'text-yea' : c === 'N' ? 'text-nay' : 'text-muted-foreground'}`}
                >
                  {CHOICE[c]} ({find().trim() ? `${shown(c).length} of ${group(c).length}` : group(c).length})
                </h3>
                <ul class="grid gap-1 text-sm sm:grid-cols-2">
                  <For each={shown(c)}>
                    {(m) => (
                      <li class="flex items-center gap-2">
                        <PartyBadge party={m.party} />
                        <Link to="/members/$memberId" params={{ memberId: m.memberId }}>
                          {m.name}
                        </Link>
                        <span class="text-xs text-muted-foreground">{m.district}</span>
                      </li>
                    )}
                  </For>
                </ul>
              </div>
            )}
          </For>
        </div>
      </Section>

      <Show when={kind() === 'confirmation' && !v().journalText}>
        <p class="mt-8 text-sm text-muted-foreground">
          The Legislature prints confirmation votes in a supplement to the Journal, which we don’t have.
        </p>
      </Show>
      <Show when={v().journalText}>
        <div class="mt-8 max-w-4xl border-t">
          <Fold summary="Original Journal text">
            <JournalText text={v().journalText!} url={v().journalUrl} />
          </Fold>
        </div>
      </Show>
      <RecordFoot record={v()} />
    </Container>
  );
}

function heading(v: Vote): string {
  const motion = voteMotion(v.title);
  const named = v.billNumber ?? voteVersion(v.title);
  if (!named) return motion;
  return `${named}: ${motion}`;
}
