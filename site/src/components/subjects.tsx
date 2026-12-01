// Bill subjects: the picker above the bills list and the pills on a bill page.
import { For, Show, createMemo, createSignal } from 'solid-js';
import { fmt, subjectName } from '~/lib/format';
import { cn } from '~/lib/utils';

export interface SubjectCount {
  name: string;
  count: number;
}

const pill =
  'inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium whitespace-nowrap no-underline';

/** One subject as a rounded link, optionally with its bill count. */
export function SubjectPill(props: { name: string; href: string; count?: number; class?: string }) {
  return (
    <a href={props.href} class={cn(pill, 'text-foreground hover:bg-accent', props.class)}>
      {subjectName(props.name)}
      <Show when={props.count !== undefined}>
        <span class="text-muted-foreground tabular-nums">{fmt(props.count!)}</span>
      </Show>
    </a>
  );
}

/** How many of the most common subjects show as pills before "All subjects". */
const TOP = 12;
/** Phones show fewer, so the pills don't push the table off the first screen. */
const TOP_PHONE = 6;

/**
 * Subject filter for a list of bills: the most common subjects as pills, the selected one
 * highlighted with a clear button, and every subject in a searchable A–Z panel.
 */
export function SubjectPicker(props: {
  subjects: SubjectCount[];
  active: string | null;
  link: (subject?: string) => string;
}) {
  const [open, setOpen] = createSignal(false);
  const [filter, setFilter] = createSignal('');
  const activeCount = () => props.subjects.find((s) => s.name === props.active)?.count;
  const top = () => props.subjects.filter((s) => s.name !== props.active).slice(0, TOP);
  const groups = createMemo(() => {
    const f = filter().trim().toLowerCase();
    const by = new Map<string, SubjectCount[]>();
    for (const s of [...props.subjects].sort((a, b) => a.name.localeCompare(b.name))) {
      if (f && !s.name.toLowerCase().includes(f)) continue;
      const letter = s.name[0]!;
      by.set(letter, [...(by.get(letter) ?? []), s]);
    }
    return [...by.entries()];
  });

  return (
    <Show
      when={props.subjects.length}
      fallback={
        <p class="mb-4 text-sm text-muted-foreground">
          The Legislature's records have no subjects for bills in this legislature.
        </p>
      }
    >
      <div class="mb-4 grid gap-2">
        <div class="flex flex-wrap items-center gap-1.5">
          <span class="mr-1 text-sm font-medium text-muted-foreground">Subjects</span>
          <Show when={props.active}>
            <a
              href={props.link()}
              class={cn(pill, 'border-transparent bg-primary text-primary-foreground hover:opacity-90')}
              aria-label={`Clear subject filter: ${subjectName(props.active!)}`}
            >
              {subjectName(props.active!)}
              <span class="tabular-nums opacity-75">{fmt(activeCount() ?? 0)}</span>
              <span aria-hidden="true">✕</span>
            </a>
          </Show>
          <For each={top()}>
            {(s, i) => (
              <SubjectPill
                name={s.name}
                count={s.count}
                href={props.link(s.name)}
                class={i() >= TOP_PHONE ? 'hidden sm:inline-flex' : undefined}
              />
            )}
          </For>
          <button
            type="button"
            class={cn(pill, 'cursor-pointer border-dashed text-link hover:bg-accent')}
            aria-expanded={open()}
            aria-controls="all-subjects"
            onClick={() => setOpen(!open())}
          >
            {open() ? 'Hide subjects' : `All ${fmt(props.subjects.length)} subjects`}
          </button>
        </div>
        <Show when={open()}>
          <div id="all-subjects" class="grid gap-3 rounded-lg border bg-card p-3">
            <input
              type="search"
              placeholder="Find a subject"
              aria-label="Find a subject"
              class="h-9 w-full max-w-xs rounded-md border bg-background px-3 text-sm"
              value={filter()}
              onInput={(e) => setFilter(e.currentTarget.value)}
              ref={(el) => setTimeout(() => el.focus())}
            />
            <Show when={groups().length} fallback={<p class="text-sm text-muted-foreground">No subject matches.</p>}>
              <div class="columns-1 gap-6 text-sm sm:columns-2 lg:columns-4">
                <For each={groups()}>
                  {([letter, subs]) => (
                    <div class="mb-3 break-inside-avoid">
                      <div class="text-xs font-semibold text-muted-foreground">{letter}</div>
                      <ul>
                        <For each={subs}>
                          {(s) => (
                            <li class="flex justify-between gap-2 py-0.5">
                              <a
                                href={props.link(s.name)}
                                onClick={() => setOpen(false)}
                                class={s.name === props.active ? 'font-semibold text-foreground' : undefined}
                              >
                                {subjectName(s.name)}
                              </a>
                              <span class="text-muted-foreground tabular-nums">{fmt(s.count)}</span>
                            </li>
                          )}
                        </For>
                      </ul>
                    </div>
                  )}
                </For>
              </div>
            </Show>
          </div>
        </Show>
      </div>
    </Show>
  );
}

/** How many of a bill's subjects show before "+N more". */
const SHOWN = 8;

/** A bill's subjects: the most telling few, then the rest alphabetically behind a toggle. */
export function BillSubjects(props: { subjects: string[]; link: (subject: string) => string }) {
  const [all, setAll] = createSignal(false);
  const rest = () => props.subjects.slice(SHOWN).sort((a, b) => a.localeCompare(b));
  return (
    <div class="flex flex-wrap items-center gap-1.5">
      <span class="mr-1 text-sm font-medium text-muted-foreground">Subjects</span>
      <For each={props.subjects.slice(0, SHOWN)}>{(s) => <SubjectPill name={s} href={props.link(s)} />}</For>
      <Show when={all()}>
        <For each={rest()}>{(s) => <SubjectPill name={s} href={props.link(s)} />}</For>
      </Show>
      <Show when={rest().length}>
        <button
          type="button"
          class={cn(pill, 'cursor-pointer border-dashed text-link hover:bg-accent')}
          aria-expanded={all()}
          onClick={() => setAll(!all())}
        >
          {all() ? 'Show fewer' : `+${rest().length} more`}
        </button>
      </Show>
    </div>
  );
}
