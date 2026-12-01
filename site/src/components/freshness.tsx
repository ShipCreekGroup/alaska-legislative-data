// How current the data is: the footer line on every page, a warning when the nightly update
// hasn't run, and the "Changed ..." note on record pages.
import { Show, createSignal, onMount } from 'solid-js';
import { akDateTime, date, freshnessText } from '~/lib/format';
import type { Freshness, Meta } from '~/lib/types';

/** The nightly update runs once a day; two days without one means it has failed. */
const STALE_AFTER_MS = 2 * 24 * 60 * 60 * 1000;

export function DataFreshness(props: { meta: Meta }) {
  return (
    <>
      Checked against akleg.gov {akDateTime(props.meta.fetched)}.
      <Show when={props.meta.changed}>{(c) => <> Latest change {date(c())}.</>}</Show>
    </>
  );
}

/**
 * Shown when the data is more than two days old. Rendered pages are cached until the next data
 * update, so the age is worked out in the browser, after the page loads.
 */
export function StaleNotice(props: { meta: Meta }) {
  const [now, setNow] = createSignal<number>();
  onMount(() => setNow(Date.now()));
  const days = () => {
    const n = now();
    if (n === undefined) return 0;
    const age = n - new Date(props.meta.fetched).getTime();
    return age > STALE_AFTER_MS ? Math.floor(age / (24 * 60 * 60 * 1000)) : 0;
  };
  return (
    <Show when={days()}>
      <div role="status" class="border-b border-gold/40 bg-gold/15 px-4 py-2 text-center text-sm">
        This data was last checked against akleg.gov {days()} days ago, on {akDateTime(props.meta.fetched)}. The
        nightly update may have failed.
      </div>
    </Show>
  );
}

export function RecordFreshness(props: { record: Freshness }) {
  return (
    <Show when={freshnessText(props.record)}>
      {(text) => (
        <span class="text-xs text-muted-foreground" title="Compared nightly with the Legislature's records">
          {text()}
        </span>
      )}
    </Show>
  );
}
