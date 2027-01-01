# Alaska Legislative Data website

A page for every bill, bill version, roll-call vote, legislator term, person and legislature, all
rendered on the server so search engines and AI agents can read them without JavaScript.

Built with TanStack Start (SolidJS), TanStack Router, Tailwind and shadcn-style components on Kobalte.

## Pages

| Path                                                           | What                                                             |
| -------------------------------------------------------------- | ---------------------------------------------------------------- |
| `/bills/<BillId>`                                              | A bill: where it stands, why, and its history in one timeline    |
| `/bill-versions/<BillVersionId>`                               | Full text of one version                                         |
| `/votes/<VoteId>`                                              | One roll call: what was voted on, who voted how, party breakdown |
| `/members/<MemberId>`                                          | One legislator's term and voting record                          |
| `/people/<PersonId>`                                           | One legislator's whole career                                    |
| `/legislatures/<n>`                                            | One legislature                                                  |
| `/bills`, `/votes`, `/legislators`, `/people`, `/legislatures` | Lists, filterable by legislature and searchable                  |
| `/data/<type>/<id>.json`                                       | The JSON behind any record page                                  |
| `/sitemap.xml`, `/robots.txt`, `/llms.txt`                     | For search engines and language models                           |
| `/ask`, `/developers`                                          | Prompt for AI assistants; downloads and the live API builder     |

Every page has a title, description, canonical URL, breadcrumbs and schema.org JSON-LD.

What the pages say in plain English is worked out in `src/lib`, in modules without imports from the
app so that Node can test them: `motion.ts` (names a vote), `votes.ts` (its result and what it
takes to win), `amendment.ts` (an amendment's text as a diff), `billtext.ts` and `placement.ts`
(where each amendment changes the bill, worked out by `scripts/extract.ts`), `timeline.ts` (a bill's actions,
amendments and votes in one list, and its status) and `statement.ts` (the sponsor's argument without the letterhead).

## Run locally

```bash
pnpm install
node scripts/extract.ts path/to/ak_leg.duckdb .data   # one JSON file per page, about 60,000 (~750 MB)
pnpm dev                                              # http://localhost:3000
```

`pnpm test` runs the extract tests.

## Deploy to Cloudflare

Pages are rendered on request by a Cloudflare Worker that reads the JSON files from R2. Rendered
pages are kept in Cloudflare's edge cache, keyed by the data's last-updated date, so each page is
rendered at most once per nightly update (`src/start.ts`). Browsers keep pages for 5 minutes.

### Data

The nightly job (`.github/workflows/scrape.yml`) runs `scripts/extract.ts` on the new
`ak_leg.duckdb` and syncs the output to `site/latest/` in the `R2_BUCKET` bucket with
`rclone sync --checksum`, uploading `meta.json` last.

- The same database always gives byte-identical files, and a record's file changes only when its
  data does, so a night with no new legislative activity uploads just `meta.json`.
  `test/extract.test.ts` checks this on a slice of the 34th Legislature in `test/fixture`.
- The job refuses to sync if it would delete more than 500 files, since a broken extract would
  otherwise take those pages off the site. Ids are permanent, so real deletions are rare.
- When each legislature was last checked against akleg.gov comes from the database's `fetches`
  table and lives only in `meta.json`; `src/server/store.ts` adds it to records as `checked` when
  serving them. Databases built before that table existed use the file's modification time for
  every legislature.

### Code

The site is served at https://legislature.shipcreekgroup.app. `wrangler.jsonc` names the
Cloudflare account, the domain and the R2 bucket. Canonical links, sitemaps and structured data use
the address in `SITE_URL` (`src/lib/format.ts`); set `VITE_SITE_URL` when building to serve it
somewhere else.

`.github/workflows/deploy-site.yml` deploys the Worker when `site/` changes on `main`, or when run
by hand. It needs a `CLOUDFLARE_API_TOKEN` Actions secret: a token made from the "Edit Cloudflare
Workers" template, for Ship Creek Group's account and the `shipcreekgroup.app` zone.

To deploy by hand, sign in to Ship Creek Group's Cloudflare account (see below), then run
`pnpm deploy:worker`.

Wrangler can keep a separate sign-in per folder. To use Ship Creek Group's account in every folder
under `~/code/scg` and your own account everywhere else:

```bash
pnpm exec wrangler auth create <name>      # opens the browser; sign in with your SCG login
pnpm exec wrangler auth activate <name> ~/code/scg
```

`pnpm preview:worker` builds the Worker and runs it locally with `wrangler dev`. Its R2 bucket is a
local simulation, empty until you add files with
`pnpm exec wrangler r2 object put alaska-legislative-data/site/latest/<path> --file <file> --local`;
a page whose file is missing is a 404.
