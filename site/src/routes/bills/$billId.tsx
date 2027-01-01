import { Link, createFileRoute } from '@tanstack/solid-router';
import { For, Show, createMemo } from 'solid-js';
import { Badge } from '~/components/ui/badge';
import { buttonVariants } from '~/components/ui/button';
import { Breadcrumbs, Clamp, Container, PageTitle, RecordFoot, Section } from '~/components/site';
import { BillSubjects } from '~/components/subjects';
import { Fold } from '~/components/journal';
import { STATUS_STEP, Timeline } from '~/components/timeline';
import { fetchBill } from '~/server/fns';
import { SITE_URL, akleg, billTitle, clip, date, legName, memberTitleShort, officialTitle } from '~/lib/format';
import { paths } from '~/lib/paths';
import { statementBody } from '~/lib/statement';
import { billStatus, properNames, statusEvent, timeline } from '~/lib/timeline';
import { cn } from '~/lib/utils';
import { billSummary as summary } from '~/lib/summaries';
import { seo } from '~/lib/seo';
import type { Bill, Sponsor } from '~/lib/types';
import { href } from '~/lib/search';

const crumbsFor = (b: Bill) => [
  { name: 'Home', path: '/' },
  { name: legName(b.legislature), path: `/legislatures/${b.legislature}` },
  { name: 'Bills', path: href('/bills', { legislature: b.legislature }) },
  { name: b.number, path: `/bills/${encodeURIComponent(b.id)}` },
];

export const Route = createFileRoute('/bills/$billId')({
  loader: ({ params }) => fetchBill({ data: { id: params.billId } }),
  head: ({ loaderData: b }) => {
    if (!b) return {};
    const path = `/bills/${encodeURIComponent(b.id)}`;
    return seo({
      title: `${b.number} (${legName(b.legislature)}): ${b.title ?? 'Alaska bill'}`,
      description: clip(summary(b)),
      path,
      crumbs: crumbsFor(b),
      record: true,
      modified: b.changed ?? b.trackedSince,
      jsonLd: {
        '@type': 'Legislation',
        name: `${b.number}: ${b.title ?? ''}`.trim(),
        legislationIdentifier: b.number,
        legislationType: 'Bill',
        legislationJurisdiction: { '@type': 'AdministrativeArea', name: 'Alaska' },
        legislationPassedBy: {
          '@type': 'GovernmentOrganization',
          name: `${legName(b.legislature)}, Alaska State Legislature`,
        },
        dateModified: b.statusDate ?? undefined,
        keywords: b.subjects?.join(', '),
        workExample: b.versions.map((v) => ({
          '@type': 'Legislation',
          name: v.name,
          url: `${SITE_URL}/bill-versions/${encodeURIComponent(v.id)}`,
          legislationDate: v.introDate,
        })),
        sameAs: akleg.bill(b.legislature, b.number),
      },
    });
  },
  component: BillPage,
});

const TONE = { good: 'yea', bad: 'nay' } as const;

function BillPage() {
  const b = Route.useLoaderData();
  const status = () => billStatus(b(), new Date().toISOString().slice(0, 10));
  const latest = () => b().versions.at(-1);
  const official = () => latest() && officialTitle(latest()!.title);
  const primes = () => b().sponsors.filter((s) => s.prime);
  const others = () => b().sponsors.filter((s) => !s.prime);
  const events = createMemo(() => timeline(b()));
  const settledBy = () => statusEvent(events(), status(), b().actions);
  return (
    <Container>
      <Breadcrumbs crumbs={crumbsFor(b()).slice(1)} />
      <PageTitle
        title={
          <>
            {b().number} <span class="font-semibold text-muted-foreground">{billTitle(b().title)}</span>
          </>
        }
      />
      <div class="grid max-w-3xl gap-3">
        <Show when={status()}>
          {(s) => (
            <p class="flex flex-wrap items-center gap-2 text-sm">
              <Badge variant={s().tone ? TONE[s().tone!] : 'secondary'} class="text-sm whitespace-normal">
                {s().text}
              </Badge>
              <Show when={s().date}>
                <Show when={settledBy()} fallback={<span class="text-muted-foreground">{date(s().date)}</span>}>
                  <a href={`#${STATUS_STEP}`}>{date(s().date)}</a>
                </Show>
              </Show>
            </p>
          )}
        </Show>
        <Show when={primes().length}>
          <div class="text-sm">
            Sponsored by{' '}
            <For each={primes()}>
              {(s, i) => (
                <>
                  {i() ? ', ' : ''}
                  <SponsorName sponsor={s} />
                </>
              )}
            </For>
            <Show when={others().length}>
              <details class="text-sm [&:not([open])]:inline-block">
                <summary class="ml-1 cursor-pointer list-none text-link hover:underline">
                  and {others().length} cosponsor{others().length === 1 ? '' : 's'}
                </summary>
                <span class="block pt-1 text-muted-foreground">
                  <For each={others()}>
                    {(s, i) => (
                      <>
                        {i() ? ', ' : ''}
                        <SponsorName sponsor={s} />
                      </>
                    )}
                  </For>
                </span>
              </details>
            </Show>
          </div>
        </Show>
        <Show when={official()}>
          {(t) => (
            <Clamp long={t().length > 280} lines={3} class="text-[15px] leading-relaxed">
              {t()}
            </Clamp>
          )}
        </Show>
        <Show when={latest()}>
          {(v) => (
            <p>
              <a
                href={v().hasText ? paths.version(v().id) : v().pdfUrl}
                class={cn(buttonVariants({ variant: 'outline', size: 'sm' }), 'no-underline')}
              >
                {v().hasText ? 'Read the bill' : 'Read the bill (PDF)'}
              </a>
            </p>
          )}
        </Show>
      </div>

      <Show when={b().statementUrl}>
        <Section title="Why the sponsor wants it">
          <div class="max-w-3xl text-[15px] leading-relaxed">
            <Show
              when={b().statement}
              fallback={
                <a href={b().statementUrl!} rel="external">
                  Read the sponsor’s statement ↗
                </a>
              }
            >
              <Statement text={b().statement!} url={b().statementUrl!} />
            </Show>
          </div>
        </Section>
      </Show>

      <Section title="History">
        <Show
          when={events().length}
          fallback={<p class="text-muted-foreground">No actions on this bill are recorded.</p>}
        >
          <Timeline events={events()} status={settledBy()} />
        </Show>
      </Section>

      <div class="mt-10 max-w-4xl border-t">
        <Show when={b().versions.length}>
          <Fold summary={`All versions (${b().versions.length})`}>
            <ul class="grid gap-1.5 text-sm">
              <For each={b().versions}>
                {(v) => (
                  <li class="flex flex-wrap gap-x-4">
                    <Link to="/bill-versions/$versionId" params={{ versionId: v.id }} class="font-medium">
                      {v.name}
                    </Link>
                    <span class="text-muted-foreground">
                      {[
                        date(v.introDate, 'short'),
                        v.passedHouse && `passed House ${date(v.passedHouse, 'short')}`,
                        v.passedSenate && `passed Senate ${date(v.passedSenate, 'short')}`,
                      ]
                        .filter(Boolean)
                        .join(' · ')}
                    </span>
                    <a href={v.pdfUrl} rel="external">
                      PDF ↗
                    </a>
                  </li>
                )}
              </For>
            </ul>
          </Fold>
        </Show>
        <Show when={b().subjects?.length}>
          <Fold summary={`Subjects (${b().subjects!.length})`}>
            <BillSubjects
              subjects={b().subjects!}
              link={(subject) => href('/bills', { legislature: b().legislature, subject })}
            />
          </Fold>
        </Show>
      </div>
      <RecordFoot record={b()}>
        <a href={akleg.bill(b().legislature, b().number)} rel="external">
          Official page on akleg.gov ↗
        </a>
      </RecordFoot>
    </Container>
  );
}

function SponsorName(props: { sponsor: Sponsor }) {
  const s = () => props.sponsor;
  return (
    <Show
      when={s().memberId}
      fallback={`${s().chamber === 'H' ? 'House' : 'Senate'} ${properNames(s().name)} Committee`}
    >
      <Link to="/members/$memberId" params={{ memberId: s().memberId! }}>
        {memberTitleShort(s().chamber)} {s().name}
      </Link>
      <Show when={s().party}> ({s().party})</Show>
    </Show>
  );
}

/** Starts at the argument itself; the letterhead above it is in the original. */
function Statement(props: { text: string; url: string }) {
  const body = () => statementBody(props.text);
  return (
    <>
      <Clamp long={body().join(' ').length > 500} lines={6}>
        <For each={body()}>{(p) => <p class="mb-2 last:mb-0">{p}</p>}</For>
      </Clamp>
      <a class="mt-1 inline-block text-sm" href={props.url} rel="external">
        Original document ↗
      </a>
    </>
  );
}
