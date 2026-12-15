// How current the data is: the footer line on every page, a warning when the nightly update
// hasn't run, and the "Changed ... · Checked ..." note on record pages.
import { Show, createSignal, onMount } from 'solid-js';
import { akDate, akDateTime, date, freshnessText } from '~/lib/format';
import type { Freshness, Meta } from '~/lib/types';

/** The nightly update runs once a day; two days without one means it has failed. */
const STALE_AFTER_MS = 2 * 24 * 60 * 60 * 1000;

export function DataFreshness(props: { meta: Meta }) {
  return (
    <>
      Last checked against akleg.gov {akDateTime(props.meta.fetched)}.
      <Show when={props.meta.changed}>{(c) => <> Latest change {date(c())}.</>}</Show>
    </>
  );
}

/**
 * Shown when `checked`, the time the current legislature was last checked against akleg.gov, is
 * more than two days ago. Rendered pages are cached until the next data update, so the age is
 * worked out in the browser, after the page loads.
 */
export function StaleNotice(props: { checked: string }) {
  const [now, setNow] = createSignal<number>();
  onMount(() => setNow(Date.now()));
  const days = () => {
    const n = now();
    if (n === undefined) return 0;
    const age = n - new Date(props.checked).getTime();
    return age > STALE_AFTER_MS ? Math.floor(age / (24 * 60 * 60 * 1000)) : 0;
  };
  return (
    <Show when={days()}>
      <div role="status" class="border-b border-gold/40 bg-gold/15 px-4 py-2 text-center text-sm">
        This page's data was last checked against akleg.gov {days()} days ago, on {akDateTime(props.checked)}. The
        nightly update may have failed.
      </div>
    </Show>
  );
}

/** "Changed November 22, 2026 · Checked November 29, 2026" beside a record's title. */
export function RecordFreshness(props: { record: Freshness }) {
  const parts = () =>
    [freshnessText(props.record), props.record.checked ? `Checked ${akDate(props.record.checked)}` : null].filter(
      Boolean,
    );
  return (
    <Show when={parts().length}>
      <span
        class="text-xs text-muted-foreground"
        title={
          props.record.checked
            ? `This legislature was last checked against akleg.gov ${akDateTime(props.record.checked)}`
            : undefined
        }
      >
        {parts().join(' · ')}
      </span>
    </Show>
  );
}
