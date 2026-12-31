import { For } from 'solid-js';
import { underlined } from '~/lib/format';

/** Text as the Journal prints it, with the words an amendment adds to existing law underlined. */
export function JournalText(props: { text: string }) {
  return (
    <pre class="max-w-4xl overflow-x-auto rounded-xl border bg-card p-5 font-mono text-[13px] leading-relaxed whitespace-pre-wrap">
      <For each={underlined(props.text)}>{(t) => (t.added ? <u>{t.text}</u> : t.text)}</For>
    </pre>
  );
}
