// An amendment as a colored diff, and the Journal's own text behind a toggle.
import { For, Show, createSignal, type JSX } from 'solid-js';
import { isRenumbering, parseAmendment, type Hunk, type Paragraph, type Part } from '~/lib/amendment';
import { underlined } from '~/lib/format';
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

/** What an amendment takes out of the bill (red) and puts in (green), place by place. */
export function AmendmentDiff(props: { text: string }) {
  const hunks = () => parseAmendment(props.text);
  const long = () => props.text.length > 2500;
  const [open, setOpen] = createSignal(false);
  const main = () => hunks().filter((h) => !isRenumbering(h));
  const renumbering = () => hunks().filter(isRenumbering);
  const marks = () =>
    hunks().some((h) => h.parts.some((p) => p.kind === 'insert' && p.text.some((t) => t.spans.some((s) => s.mark))));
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
        <Hunks hunks={main()} />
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
