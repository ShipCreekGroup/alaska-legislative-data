// Server functions: the only way pages get data. They run on the server during SSR and are called
// over HTTP during client navigation.
import { voteMotion } from '~/lib/format';
import { createServerFn } from '@tanstack/solid-start';
import { notFound } from '@tanstack/solid-router';
import { getDoc, getMeta, getPeopleIndex } from './store';
import type { Bill, BillVersion, Legislature, Member, Meta, Page, Person, PersonIndexRow, Vote } from '~/lib/types';

export const PAGE_SIZE = 100;

function paginate<T>(items: T[], page: number, size = PAGE_SIZE): Page<T> {
  const pages = Math.max(1, Math.ceil(items.length / size));
  const p = Math.min(Math.max(1, page), pages);
  return { items: items.slice((p - 1) * size, p * size), total: items.length, page: p, pages };
}

const matches = (q: string | undefined, ...fields: (string | null | undefined)[]) => {
  if (!q) return true;
  // 'HB16' and 'hb 16' are the same bill, and every word has to appear somewhere.
  const words = q
    .toLowerCase()
    .replace(/\b(hb|sb|hr|sr|hjr|sjr|hcr|scr)\s*(\d+)\b/g, '$1 $2')
    .match(/[hs](?:b|r|jr|cr) \d+|\S+/g);
  const text = fields.filter(Boolean).join(' ').toLowerCase();
  return !!words?.every((w) => (/ \d+$/.test(w) ? new RegExp(`\\b${w}\\b`).test(text) : text.includes(w)));
};

async function must<T>(p: Promise<T | null>): Promise<T> {
  const v = await p;
  if (v === null) throw notFound();
  return v;
}

export const fetchMeta = createServerFn({ method: 'GET' }).handler(() => must(getMeta<Meta>()));

type ListInput = { legislature: number; page?: number; q?: string; chamber?: string };

export const fetchLegislatureSummary = createServerFn({ method: 'GET' })
  .validator((d: { legislature: number }) => d)
  .handler(async ({ data }) => {
    const leg = await must(getDoc<Legislature>('legislatures', data.legislature));
    const meta = await must(getMeta<Meta>());
    return {
      number: leg.number,
      changed: leg.changed,
      trackedSince: leg.trackedSince,
      checked: leg.checked,
      counts: { bills: leg.bills.length, votes: leg.votes.length, members: leg.members.length },
      members: leg.members,
      recentVotes: leg.votes.slice(0, 10),
      closeVotes: [...leg.votes]
        .filter((v) => v.y + v.n >= 15 && v.n > 0)
        .sort((a, b) => Math.abs(a.y - a.n) - Math.abs(b.y - b.n))
        .slice(0, 10),
      legislatures: meta.legislatures.map((l) => l.number),
    };
  });

export const fetchBills = createServerFn({ method: 'GET' })
  .validator((d: ListInput & { subject?: string }) => d)
  .handler(async ({ data }) => {
    const leg = await must(getDoc<Legislature>('legislatures', data.legislature));
    const counts = new Map<string, number>();
    for (const b of leg.bills) for (const s of b.subjects ?? []) counts.set(s, (counts.get(s) ?? 0) + 1);
    const subjects = [...counts.entries()]
      .map(([name, count]) => ({ name, count }))
      .sort((a, b) => b.count - a.count || a.name.localeCompare(b.name));
    // Subjects are stored in capitals; a hand-typed ?subject=education should still match.
    const wanted = data.subject?.toLowerCase();
    const subject = wanted ? (subjects.find((s) => s.name.toLowerCase() === wanted)?.name ?? null) : null;
    const rows = leg.bills.filter(
      (b) =>
        matches(data.q, b.number, b.title, ...(b.subjects ?? [])) &&
        (!data.subject || (subject !== null && b.subjects?.includes(subject))),
    );
    return {
      ...paginate(rows, data.page ?? 1),
      subjects,
      subject,
      suggestions: data.subject && !subject ? similarSubjects(data.subject, subjects) : [],
    };
  });

/** Subjects sharing a word with an unknown subject name, most common first. */
function similarSubjects(name: string, subjects: { name: string; count: number }[]): string[] {
  const words = name
    .toLowerCase()
    .split(/[^a-z]+/)
    .filter((w) => w.length >= 3);
  return subjects
    .filter((s) => words.some((w) => s.name.toLowerCase().includes(w)))
    .slice(0, 6)
    .map((s) => s.name);
}

export const fetchVotes = createServerFn({ method: 'GET' })
  .validator((d: ListInput) => d)
  .handler(async ({ data }) => {
    const leg = await must(getDoc<Legislature>('legislatures', data.legislature));
    const rows = leg.votes.filter(
      (v) =>
        (!data.chamber || v.chamber === data.chamber) &&
        matches(data.q, v.billNumber, v.billTitle, v.title, v.description, voteMotion(v.title)),
    );
    return paginate(rows, data.page ?? 1);
  });

export const fetchMembers = createServerFn({ method: 'GET' })
  .validator((d: ListInput) => d)
  .handler(async ({ data }) => {
    const leg = await must(getDoc<Legislature>('legislatures', data.legislature));
    return leg.members.filter(
      (m) => (!data.chamber || m.chamber === data.chamber) && matches(data.q, m.name, m.district, m.code),
    );
  });

export const fetchBill = createServerFn({ method: 'GET' })
  .validator((d: { id: string }) => d)
  .handler(({ data }) => must(getDoc<Bill>('bills', data.id)));

export const fetchBillVersion = createServerFn({ method: 'GET' })
  .validator((d: { id: string }) => d)
  .handler(({ data }) => must(getDoc<BillVersion>('bill-versions', data.id)));

export const fetchVote = createServerFn({ method: 'GET' })
  .validator((d: { id: string }) => d)
  .handler(({ data }) => must(getDoc<Vote>('votes', data.id)));

export const fetchMember = createServerFn({ method: 'GET' })
  .validator((d: { id: string; page?: number; q?: string; choice?: string }) => d)
  .handler(async ({ data }) => {
    const m = await must(getDoc<Member>('members', data.id));
    const rows = m.votes.filter(
      (v) =>
        (!data.choice || v.choice === data.choice) &&
        matches(data.q, v.billNumber, v.billTitle, v.title, voteMotion(v.title)),
    );
    const { votes: _all, ...rest } = m;
    return { ...rest, votesPage: paginate(rows, data.page ?? 1) };
  });

export const fetchPerson = createServerFn({ method: 'GET' })
  .validator((d: { id: string }) => d)
  .handler(({ data }) => must(getDoc<Person>('people', data.id)));

export const fetchPeople = createServerFn({ method: 'GET' })
  .validator((d: { q?: string; page?: number }) => d)
  .handler(async ({ data }) => {
    const all = await must(getPeopleIndex<PersonIndexRow[]>());
    return paginate(
      all.filter((p) => matches(data.q, p.name)),
      data.page ?? 1,
      200,
    );
  });
