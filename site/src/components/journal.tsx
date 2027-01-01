// An amendment as a colored diff, and the Journal's own text behind a toggle.
import { For, Show, createSignal, type JSX } from 'solid-js';
import { isRenumbering, parseAmendment, type Hunk, type Paragraph, type Part } from '~/lib/amendment';
import { underlined } from '~/lib/format';
import type { Block, BudgetRow, Excerpt, Placement } from '~/lib/placement';
import { cn } from '~/lib/utils';

export function Fold(props: { summary: JSX.Element; children: JSX.Element; id?: string; class?: string }) {
  return (
    <details id={props.id} class={cn('border-b py-3', props.class)}>
      <summary class="cursor-pointer text-sm font-medium text-muted-foreground hover:text-foreground">
        {props.summary}
      </summary>
      <div class="pt-3">{props.children}</div>
    </details>
  );
}

/** Text as the Journal prints it, with the words an amendment adds to existing law underlined. */
export function JournalText(props: { text: string; url?: string | null }) {
  return (
    <div class="grid gap-2">
      <Show when={props.url}>
        <a class="text-sm" href={props.url!} rel="external">
          Official Journal (PDF) ↗
        </a>
      </Show>
      <pre class="max-h-[32rem] max-w-4xl overflow-auto rounded-lg border bg-card p-4 font-mono text-xs leading-relaxed whitespace-pre-wrap">
        <For each={underlined(props.text)}>{(t) => (t.added ? <u>{t.text}</u> : t.text)}</For>
      </pre>
    </div>
  );
}

function Paragraphs(props: { text: Paragraph[]; kind: Part['kind'] }) {
  return (
    <For each={props.text}>
      {(p) => (
        <p
          class={p.pre ? 'overflow-x-auto font-mono text-xs whitespace-pre' : undefined}
          style={p.indent && !p.pre ? { 'padding-left': `${p.indent * 1.25}rem` } : undefined}
        >
          <For each={p.spans}>
            {(s) =>
              props.kind === 'insert' && s.mark === 'new' ? (
                <ins class="rounded-sm bg-yea/20 font-medium text-foreground underline decoration-yea decoration-2 underline-offset-2">
                  {s.text}
                </ins>
              ) : props.kind === 'insert' && s.mark === 'old' ? (
                <del class="rounded-sm bg-nay/15 text-nay line-through">{s.text}</del>
              ) : (
                s.text
              )
            }
          </For>
        </p>
      )}
    </For>
  );
}

const SIGN = { delete: '−', insert: '+', note: '' } as const;
const LABEL = { delete: 'Removes', insert: 'Adds', note: '' } as const;

function Hunks(props: { hunks: Hunk[] }) {
  return (
    <For each={props.hunks}>
      {(h) => (
        <section class="border-b last:border-0">
          <Show when={h.where}>
            <h4 class="bg-muted/60 px-3 py-1 font-sans text-xs font-medium text-muted-foreground">{h.where}</h4>
          </Show>
          <For each={h.parts}>
            {(part) => (
              <div
                class={cn(
                  'grid grid-cols-[1.25rem_minmax(0,1fr)] px-3 py-1.5',
                  part.kind === 'delete' && 'bg-nay/10',
                  part.kind === 'insert' && 'bg-yea/10',
                )}
              >
                <span
                  aria-hidden="true"
                  class={cn('font-mono font-bold', part.kind === 'delete' ? 'text-nay' : 'text-yea')}
                >
                  {SIGN[part.kind]}
                </span>
                <div class="grid min-w-0 gap-1">
                  <span class="sr-only">{LABEL[part.kind]}</span>
                  <Show when={'what' in part && part.what}>
                    <p class="text-muted-foreground italic">{(part as { what: string }).what}</p>
                  </Show>
                  <Paragraphs text={part.text} kind={part.kind} />
                </div>
              </div>
            )}
          </For>
        </section>
      )}
    </For>
  );
}

const INS = 'rounded-sm bg-yea/20 text-foreground no-underline';
const DEL = 'rounded-sm bg-nay/15 text-nay line-through';

function BillWords(props: { block: Block }) {
  return (
    <p
      class={props.block.lead ? 'text-muted-foreground' : undefined}
      style={props.block.indent ? { 'padding-left': `${props.block.indent}rem` } : undefined}
    >
      <For each={props.block.segs}>
        {(s, i) =>
          s.k === 'ins' ? (
            <ins class={INS}>{s.t}</ins>
          ) : s.k === 'del' ? (
            <del class={cn(DEL, props.block.segs[i() + 1]?.k === 'ins' && 'mr-1')}>{s.t}</del>
          ) : s.old ? (
            <span class="text-muted-foreground">{s.t}</span>
          ) : (
            s.t
          )
        }
      </For>
    </p>
  );
}

/** The bill's own sentences, with the changes marked in them. */
function Excerpts(props: { excerpts: Excerpt[] }) {
  return (
    <For each={props.excerpts}>
      {(x) => (
        <section class="border-b last:border-0">
          <h4 class="flex flex-wrap justify-between gap-x-4 bg-muted/60 px-3 py-1 font-sans text-xs text-muted-foreground">
            <span class="font-medium text-foreground">{x.heading}</span>
            <span>
              {x.where.length > 2 ? `${x.where[0]} and ${x.where.length - 1} more places` : x.where.join('; ')}
            </span>
          </h4>
          <div class="grid gap-2 px-3 py-2.5">
            <For each={x.blocks}>
              {(y) =>
                'added' in y ? (
                  <div class="-mx-1 grid gap-1 rounded-sm bg-yea/10 px-2 py-1.5">
                    <p class="text-xs font-medium text-yea">
                      Adds {y.what?.replace(/^after$/, '') || (y.added.length > 1 ? 'these paragraphs' : 'this')}
                    </p>
                    <Paragraphs text={y.added} kind="insert" />
                  </div>
                ) : (
                  <BillWords block={y} />
                )
              }
            </For>
          </div>
        </section>
      )}
    </For>
  );
}

const dollars = (n: number) => `${n < 0 ? '−' : ''}$${Math.abs(n).toLocaleString('en-US')}`;
const change = (n: number) => (n > 0 ? `+${dollars(n)}` : dollars(n));

function BudgetTable(props: { placed: Placement }) {
  const tone = (n: number) => (n < 0 ? 'text-nay' : 'text-yea');
  const td = 'px-2 py-1.5 text-right align-top tabular-nums whitespace-nowrap sm:px-3';
  const shared = (rows: BudgetRow[]) => (rows.every((r) => r.within === rows[0]!.within) ? rows[0]!.within : null);
  return (
    <div class="overflow-x-auto border-b last:border-0">
      <table class="w-full text-sm">
        <thead>
          <tr class="border-b text-xs text-muted-foreground">
            <th scope="col" class="px-3 py-1.5 text-left font-medium">
              Budget line
            </th>
            <th scope="col" class={cn(td, 'hidden font-medium sm:table-cell')}>
              In the bill
            </th>
            <th scope="col" class={cn(td, 'font-medium')}>
              Amended
            </th>
            <th scope="col" class={cn(td, 'font-medium')}>
              Change
            </th>
          </tr>
        </thead>
        <For each={props.placed.budget}>
          {(d) => (
            <tbody class="border-b last:border-0">
              <tr>
                <th scope="colgroup" colspan={4} class="bg-muted/60 px-3 py-1 text-left text-xs font-medium">
                  {[d.agency, shared(d.rows)].filter(Boolean).join(' · ')}
                </th>
              </tr>
              <For each={d.rows}>
                {(r) => (
                  <tr>
                    <th scope="row" class="px-3 py-1.5 text-left font-normal">
                      {r.name}
                      <Show when={r.within !== shared(d.rows) && r.within}>
                        <span class="block text-xs text-muted-foreground">{r.within}</span>
                      </Show>
                    </th>
                    <td class={cn(td, 'hidden text-muted-foreground sm:table-cell')}>{dollars(r.before)}</td>
                    <td class={td}>{dollars(r.after)}</td>
                    <td class={cn(td, 'font-medium', tone(r.after - r.before))}>{change(r.after - r.before)}</td>
                  </tr>
                )}
              </For>
            </tbody>
          )}
        </For>
        <Show when={props.placed.net !== null && props.placed.budget.flatMap((d) => d.rows).length > 1}>
          <tfoot>
            <tr class="border-t font-medium">
              <th scope="row" class="px-3 py-1.5 text-left">
                Total change
              </th>
              <td class="hidden sm:table-cell" />
              <td />
              <td class={cn(td, props.placed.net && tone(props.placed.net))}>
                {props.placed.net ? change(props.placed.net) : '$0'}
              </td>
            </tr>
          </tfoot>
        </Show>
      </table>
      <Show when={props.placed.paidFrom.length}>
        <p class="border-t px-3 py-1.5 text-xs text-muted-foreground">Fund: {props.placed.paidFrom.join(', ')}</p>
      </Show>
    </div>
  );
}

/** An amendment whose changes were found in the bill; those that weren't are shown as printed. */
function Placed(props: { placed: Placement; hunks: Hunk[] }) {
  const isTitle = (h: Hunk) => /\(title (?:amendment|change)\)/i.test(h.where ?? '');
  const all = () => props.placed.plain.map((i) => props.hunks[i]!).filter(Boolean);
  const plain = () => all().filter((h) => !isTitle(h));
  const plainTitle = () => all().filter(isTitle);
  const onlyTitle = () => !props.placed.excerpts.length && !props.placed.budget.length && !plain().length;
  return (
    <>
      <Show when={props.placed.budget.length}>
        <BudgetTable placed={props.placed} />
      </Show>
      <Excerpts excerpts={props.placed.excerpts} />
      <Show when={plain().length}>
        <Show when={props.placed.excerpts.length || props.placed.budget.length}>
          <p class="px-3 pt-3 pb-1.5 text-xs text-muted-foreground">Other changes, as printed</p>
        </Show>
        <Hunks hunks={plain()} />
      </Show>
      <Show when={props.placed.title.length || plainTitle().length}>
        <Show
          when={!onlyTitle()}
          fallback={
            <>
              <Excerpts excerpts={props.placed.title} />
              <Hunks hunks={plainTitle()} />
            </>
          }
        >
          <details>
            <summary class="cursor-pointer px-3 py-1.5 text-xs text-muted-foreground">
              The bill’s title changes to match
            </summary>
            <Excerpts excerpts={props.placed.title} />
            <Hunks hunks={plainTitle()} />
          </details>
        </Show>
      </Show>
    </>
  );
}

/** What an amendment takes out of the bill (red) and puts in (green), place by place. */
export function AmendmentDiff(props: { text: string; placed?: Placement }) {
  const hunks = () => parseAmendment(props.text);
  const long = () =>
    (props.placed ? JSON.stringify([props.placed.excerpts, props.placed.budget]).length : props.text.length) > 2500;
  const [open, setOpen] = createSignal(false);
  const main = () => hunks().filter((h) => !isRenumbering(h));
  const renumbering = () => hunks().filter(isRenumbering);
  const marks = () =>
    hunks().some((h) => h.parts.some((p) => p.kind === 'insert' && p.text.some((t) => t.spans.some((s) => s.mark))));
  const brackets = () =>
    props.placed?.excerpts.some((x) => x.blocks.some((y) => !('added' in y) && y.segs.some((s) => s.old)));
  return (
    <div class="grid max-w-4xl gap-2">
      <div
        class={cn(
          'relative overflow-hidden rounded-lg border bg-card text-sm leading-relaxed',
          long() && !open() && 'max-h-96',
        )}
      >
        <Show when={long()}>
          <button
            type="button"
            aria-expanded={open()}
            class={cn(
              'z-10 cursor-pointer text-sm font-medium text-link',
              open()
                ? 'w-full border-b py-1.5'
                : 'absolute inset-x-0 bottom-0 bg-linear-to-t from-card from-40% to-transparent pt-16 pb-3',
            )}
            onClick={() => setOpen(!open())}
          >
            {open() ? 'Show less' : 'Show the whole amendment'}
          </button>
        </Show>
        <Show when={props.placed} fallback={<Hunks hunks={main()} />}>
          {(p) => <Placed placed={p()} hunks={hunks()} />}
        </Show>
      </div>
      <Show when={renumbering().length}>
        <details class="text-sm">
          <summary class="cursor-pointer text-muted-foreground">
            {renumbering().length} section number{renumbering().length === 1 ? '' : 's'} updated to match
          </summary>
          <div class="mt-2 overflow-hidden rounded-lg border bg-card leading-relaxed">
            <Hunks hunks={renumbering()} />
          </div>
        </details>
      </Show>
      <Show when={props.placed && (props.placed.excerpts.length || props.placed.title.length)}>
        <p class="text-xs text-muted-foreground">
          The bill’s words, with what the amendment <ins class={INS}>adds</ins> and <del class={DEL}>removes</del>.
          <Show when={brackets()}> The bill itself cuts words in [BRACKETS] from current law.</Show>
        </p>
      </Show>
      <Show when={marks()}>
        <p class="text-xs text-muted-foreground">
          Inside the green, <ins class="bg-yea/20 decoration-yea decoration-2">underlined</ins> words are new to state
          law and <del class="bg-nay/15 text-nay">struck</del> words would leave it.
          <Show when={/amended to read/.test(props.text)}> The rest is already law.</Show>
        </p>
      </Show>
    </div>
  );
}
