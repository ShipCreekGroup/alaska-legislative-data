import { createFileRoute } from '@tanstack/solid-router';
import { For, Show } from 'solid-js';
import { Breadcrumbs, Container, PageTitle, Pager, SearchBox } from '~/components/site';
import { BillsTable } from '~/components/lists';
import { SubjectPicker } from '~/components/subjects';
import { LegislatureSelect } from '~/components/legselect';
import { fetchBills, fetchMeta } from '~/server/fns';
import { fmt, legName, legYears, legFull, subjectName } from '~/lib/format';
import { isVariant, seo } from '~/lib/seo';
import { href, num, str } from '~/lib/search';

export const Route = createFileRoute('/bills/')({
  validateSearch: (
    s: Record<string, unknown>,
  ): { legislature?: number; q?: string; subject?: string; page?: number } => ({
    legislature: num(s.legislature),
    q: str(s.q),
    subject: str(s.subject),
    page: num(s.page),
  }),
  loaderDeps: ({ search }) => search,
  loader: async ({ deps }) => {
    const meta = await fetchMeta();
    const legislature = deps.legislature ?? meta.legislatures[0]!.number;
    const list = await fetchBills({ data: { ...deps, legislature } });
    return { list, legislature, options: meta.legislatures.filter((l) => l.bills > 0).map((l) => l.number) };
  },
  head: ({ loaderData: d, match }) => {
    if (!d) return {};
    return seo({
      title: `Bills in the ${legName(d.legislature)} (${legYears(d.legislature)})`,
      description: `All ${fmt(d.list.total)} bills and resolutions introduced in the ${legFull(d.legislature)}, with titles, subjects, versions and floor votes.`,
      path: href('/bills', { legislature: match.search.legislature }),
      crumbs: [
        { name: 'Home', path: '/' },
        { name: 'Bills', path: '/bills' },
      ],
      noindex: isVariant({ q: match.search.q, subject: match.search.subject, page: match.search.page }),
    });
  },
  component: BillsPage,
});

function BillsPage() {
  const d = Route.useLoaderData();
  const s = Route.useSearch();
  return (
    <Container>
      <Breadcrumbs
        crumbs={[
          { name: 'Home', path: '/' },
          { name: 'Bills', path: '/bills' },
        ]}
      />
      <PageTitle title={`Bills in the ${legName(d().legislature)}`}>
        Bills and resolutions introduced in {legYears(d().legislature)}. Click a bill for its versions, full text and
        every floor vote on it.
      </PageTitle>
      <div class="mb-4">
        <SearchBox q={s().q} placeholder="Bill number, title or subject" hidden={{ subject: s().subject }}>
          <LegislatureSelect value={d().legislature} options={d().options} />
        </SearchBox>
      </div>
      <SubjectPicker
        subjects={d().list.subjects}
        active={d().list.subject}
        link={(subject) => href('/bills', { legislature: s().legislature, q: s().q, subject })}
      />
      <Show when={s().subject && !d().list.subject}>
        <p class="mb-3 text-sm">
          No subject called “{s().subject}” in the {legName(d().legislature)}.{' '}
          <Show when={d().list.suggestions.length}>
            Did you mean{' '}
            <For each={d().list.suggestions}>
              {(name, i) => (
                <>
                  {i() > 0 && ', '}
                  <a href={href('/bills', { legislature: s().legislature, q: s().q, subject: name })}>
                    {subjectName(name)}
                  </a>
                </>
              )}
            </For>
            ?
          </Show>
        </p>
      </Show>
      <BillsTable bills={d().list.items} legislature={d().legislature} />
      <Pager
        {...d().list}
        noun="bills"
        href={(page) => href('/bills', { legislature: s().legislature, q: s().q, subject: s().subject, page })}
      />
    </Container>
  );
}
