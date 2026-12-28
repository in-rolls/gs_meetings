# Gram Sabha participation reports

[![Release](https://img.shields.io/github/v/release/in-rolls/gs_meetings)](https://github.com/in-rolls/gs_meetings/releases)
[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.22772026.svg)](https://doi.org/10.5281/zenodo.22772026)

Collect and standardize the Ministry of Panchayati Raj's reports on Gram Sabhas
held under the People's Plan Campaign. The reports summarize participation and
discussions at Gram Panchayat (GP) and traditional local body (TLB) level. They
can support research on local participation and planning, subject to the reporting
and coverage limits below.

## Data

The summary snapshot captured on 2026-09-11 contains **1,242,582 GP-by-edition records** from the
live report and four archives. It includes explicit source coverage gaps.
The dated collection contains **2,424,390 listing rows**. These are source entries,
not a deduplicated count of meetings. Of those entries, 1,990,571 link to a
facilitator report and 415,366 returned no report form. Several entries can
point to the same report. Of the reported attendance counts, 114 are
above 50,000, 111 of them in `PPC2018`, up to 995,084,503. We keep the
reported values and use this threshold only to flag them for review. All three
stages' tables are on Zenodo at
[doi:10.5281/zenodo.22772026](https://doi.org/10.5281/zenodo.22772026) (25 files,
341 MB, CC0; the concept DOI resolves to the newest version). Output stays
under `data/`.

**Known gap.** Report requests failed for 18,453 listings (0.8%), 18,434 in
the `PPC` (2021–22) archive and 19 in `PPC2019`. The portal returned HTTP 503
for those archives starting on 2026-09-16. These listings are marked `fetch_error` in
`feedback_links.parquet` and the failed requests are listed under
`source_errors` in `feedback/tables/manifest.json`.

| Summary edition | GP/TLB records |
|---|---:|
| `PPC2018` | 217,338 |
| `PPC2019` | 241,634 |
| `PPC2020` | 262,131 |
| `PPC` | 261,798 |
| `current` | 259,681 |

| File | Contents |
|---|---|
| `collection.sqlite` | Resumable queue of national summary requests and their geographic context |
| `raw/<edition>/*.jsonl.gz` | Original JSON response text, URL, UTC timestamp and success/failure status |
| `tables/gp_reports.parquet` | One row per GP/TLB returned by each parent report and edition |
| `tables/report_editions.parquet` | Campaign dates and target plan years stated on each edition's homepage |
| `tables/request_coverage.parquet` | Every discovered request, including successful empty responses |
| `tables/hierarchy_summaries.parquet` | Original state, district and block summary rows with geographic context |
| `tables/column_profiles.parquet` | Missingness, zeros and ranges by edition, state and count field |
| `tables/reconciliation.parquet` | GP sums compared with the immediate parent's reported totals |
| `tables/attendance_issues.json`, `tables/ambiguous_gp_keys.json` | Attendance inconsistencies and GP codes appearing under multiple parents |
| `tables/manifest.json`, `tables/SCHEMA.json`, `tables/CHECKSUMS` | Coverage, row counts, output types and SHA-256 checksums |

The dated collection uses a separate directory. Its `tables/meetings.parquet`
contains dated source listings, `duplicate_candidate_events.parquet` identifies
repeated combinations of geography/date/type, and its own coverage and manifest
files document failed routes, missing hierarchy fields and date ranges.

Facilitator reports are stored separately under `data/feedback/`:

| File | Contents |
|---|---|
| `tables/feedback.parquet` | One report per source URL: reported date, attendance, discussion indicators, photo references and provenance |
| `tables/feedback_answers.parquet` | Every question on the form with its text and yes/no answer |
| `tables/feedback_tables.parquet` | Original table headers and typed cells, including departmental representatives and participation |
| `tables/feedback_links.parquet` | One row per dated listing row: its GP-year, whether a report, an absent form, a fetch error or no request resulted, and date/type comparisons |
| `tables/feedback_coverage.parquet` | Per GP-year counts of listed meetings and each report outcome |

Compressed raw responses, schema files, checksums and coverage manifests accompany
each collection. The detailed reports take substantially longer to download than
the summary tables; all stages resume from completed requests.

See [SCHEMA.md](SCHEMA.md) for units, keys and join rules.
[Fixture documentation](tests/fixtures/SOURCES.md) lists the source URLs and capture
dates used in parser tests.

## Columns

| Columns | Meaning |
|---|---|
| `edition` | Source path: `current`, `PPC`, `PPC2020`, `PPC2019` or `PPC2018`; not an inferred observation year |
| `state_code`, `state_name` | State/UT identifier and name supplied by the portal |
| `district_code`, `district_name` | District panchayat identifier/name when present in the route |
| `block_code`, `block_name` | Intermediate/block panchayat identifier/name when present |
| `parent_level`, `parent_code` | Immediate parent used to request the GP report |
| `gp_code`, `gp_name` | GP/TLB identifier and name |
| `feedback_submitted` | Source `feedbackSubmitted`; its label suggests GPs, but values can exceed the number of GPs |
| `people_present`, `sc_present`, `st_present`, `women_present`, `shg_present` | Reported attendance totals; SHG means self-help group |
| `shg_presentation`, `mission_antyodaya_presentation` | Source counts for SHG and Mission Antyodaya presentations |
| `funds_utilized_discussion` | Source `gpdpFundUtilized`: discussion of funds utilized, **not a monetary amount** |
| `resource_discussion`, `gaps_discussion`, `resolution_passed_recorded` | Source counts for resource/gap discussions and resolutions |
| `total_gp_reported` | Source `totalGp`, populated at state level but often zero below it; not a reliable GP-row denominator |
| `source_level`, `source_tlb` | Unmodified portal hierarchy/category fields |
| `source_url`, `fetched_at` | Request URL and UTC capture timestamp |
| `raw_row` | Original row fields serialized as JSON for reprocessing |
| `observation_id` | SHA-256 of the report URL and GP code; identifies a row within a snapshot |

Codes are stored as strings and counts as nullable 64-bit integers. Missing values
remain null, separately from zero. The record key uses `edition`, `source_url`
and `gp_code`. Codes have not yet been validated against a dated LGD release;
district panchayats should not automatically be treated as administrative districts.

## Time coverage

Campaign dates, target plan years and download timestamps describe different things.
The summary responses have no meeting-date field or year parameter. The homepage
labels below are retained as metadata; they do not establish the period over which
the reported counts accumulated.

| Edition | Campaign window on homepage | Target plan year |
|---|---|---|
| `PPC2018` | 2018-10-02 to 2018-12-31 | 2019–2020 |
| `PPC2019` | 2020-05-01 to 2020-06-15 | 2020–2021 |
| `PPC2020` | 2020-10-02 to 2021-01-31 | 2021–2022 |
| `PPC` | 2021-10-02 to 2022-01-31 | 2022–2023 |
| `current` | Unverified | 2026–2027 |

These labels were checked on 2026-09-11. In particular, the archive called
`PPC2019` describes a campaign in 2020. Do not infer calendar year from its name.

Separate [Gram Sabhas held](https://gpdp.nic.in/gramSabhasHeldReport.html) and
[facilitator feedback](https://gpdp.nic.in/facilitatorFeedbackReport.html) pages
offer financial years 2022–2023 through 2025–2026. Dated listings have been verified
against the live reports and are collected separately from the summary tables.
The four archives also provide meeting dates. Actual meeting dates are stored
separately from the requested financial year and the UTC download timestamp.
For example, Ambala-I's 2024–2025 report lists Adho Majra on 2024-11-22; its PPC
archive lists a meeting on 2021-12-01.

The national download contains these observed date ranges:

| Report selection | Listing rows | Earliest date | Latest date |
|---|---:|---|---|
| `PPC2018` | 244,020 | 2018-10-02 | 2019-03-15 |
| `PPC2019` | 409,641 | 2019-10-02 | 2020-06-15 |
| `PPC2020` | 286,104 | 2020-10-02 | 2021-05-31 |
| `PPC` | 297,316 | 2021-10-02 | 2022-03-27 |
| Current, 2022–2023 | 276,084 | 2022-10-02 | 2023-09-29 |
| Current, 2023–2024 | 268,973 | 2023-06-13 | 2024-10-10 |
| Current, 2024–2025 | 296,041 | 2024-10-01 | 2025-07-30 |
| Current, 2025–2026 | 346,211 | 2024-08-14 | 2026-09-16 |

**149,811 rows fall outside April–March of the requested financial year.** Their
returned dates are preserved and flagged. The report selector is not a reliable
substitute for the actual date; these ranges also do not establish continuous
coverage between the earliest and latest observations.

## Coverage and interpretation

- Counts are administrative reports entered by field agencies. They do not establish
  independently observed attendance, unique participants or a census of meetings.
- Some reports have a subgroup count larger than total attendance. The summary
  export identifies these in `attendance_issues.json`; values are preserved for
  investigation. Facilitator exports also flag attendance inconsistencies.
- Attendance categories overlap: a participant may be a woman, SC and an SHG member.
  Do not add these columns to estimate total attendance.
- The current homepage names plan year 2026–2027, while the summary page contains
  older dates. Neither establishes the observation period of its live counts.
- `feedbackSubmitted` is greater than one for some individual GPs. We preserve
  it without relabelling it as either distinct GPs or a verified meeting count.
- A zero report can reflect no submitted feedback; it is not proof that no meeting
  occurred. Empty arrays are saved but reported as coverage requiring investigation.
- Many listed meetings have no facilitator report. The report URL returns the
  portal's own "500 Internal Server Error" page with HTTP status 200 and no form.
  For closed campaigns this is stable: none of 1,340 rechecked 2022–2024 meetings
  had gained a form. For the live campaign it means "not filed as of
  `fetched_at`": 3% of absent 2025–26 forms appeared within days, so those were
  requested again before export. The rate
  varies sharply by state: in the 2026-09 collection about 42% of Maharashtra's
  listed current-edition meetings had no report, against about 1% in Uttar
  Pradesh. Compare rates within state and year before reading a missing report as
  a fact about one GP. The export keeps it as an outcome, not an error:
  `feedback_links.parquet` labels every listing row `report`, `form_absent`,
  `fetch_error` or `not_requested` and carries the edition, financial year, state
  and local body, and `feedback_coverage.parquet` counts these outcomes per
  GP-year. Only `fetch_error` rows are source errors and need
  `--allow-source-errors`. A form that exists but has neither a date nor any
  attendance count is exported as a report with `report_available = false`, and
  the coverage table counts such forms as `unfilled_forms`.
- `reconciliation.parquet` compares GP rows with their immediate parent only.
  Higher levels can disagree. In the [September 11 captures](tests/fixtures/SOURCES.md),
  Haryana reported attendance of 3,645,361. Its 22 district rows, captured 33 seconds
  later, sum to 3,605,509. Feedback counts were 25,723 and 25,102 respectively.
  These figures alone cannot tell us whether coverage, timing or another factor
  explains the gaps. Specify which level you use for totals.
  Run `uv run pytest -q tests/test_export.py::test_saved_summary_levels`
  to check the saved figures.
- The portal omits state codes 4 and 7 from its displayed state table. Raw state
  responses retain them; national traversal follows the displayed hierarchy.
- Some summary routes return server database errors. These remain in the request
  queue and coverage report. A failed parent request can hide additional children;
  the number of failed URLs therefore understates the number of missing GPs.
- Dated listings can repeat a local body and date. Their `id` fields are report-row
  numbers, not verified permanent event identifiers. Rows remain separate, with
  duplicate candidate event keys flagged for analysis.

## How collected

The official page's [service JavaScript](https://gpdp.nic.in/resources/js/report/analysis/summaryAnalysis-service.js)
defines four GET requests: state, district, block and GP summaries. The collector
uses those same public requests. No login is required for these aggregate reports.

| Edition | Official page | Verification |
|---|---|---|
| `current` | [Current report](https://gpdp.nic.in/summaryAnalysisReport.html) | Populated state and Haryana GP responses |
| `PPC` | [PPC archive](https://gpdp.nic.in/PPC/summaryAnalysisReport.html) | Populated state and Ambala GP responses; historically linked as 2021–2022 |
| `PPC2020` | [2020 archive](https://gpdp.nic.in/PPC2020/summaryAnalysisReport.html) | Populated state and Ambala GP responses |
| `PPC2019` | [2019 archive](https://gpdp.nic.in/PPC2019/summaryAnalysisReport.html) | Populated state and Ambala GP responses |
| `PPC2018` | [2018 archive](https://gpdp.nic.in/PPC2018/summaryAnalysisReport.html) | Populated state and Ambala GP responses |

### Handling

The hierarchy follows the portal controller: Nagaland, Mizoram and Meghalaya go
directly from state to GP/TLB; Puducherry goes from state to block; district rows
with level `V` go directly to GP rather than through a block. Other districts use
level `I` and a block listing. Missing hierarchy fields are retained as routing
gaps while valid siblings continue. Archive paths use the same service request shapes; geographic coverage
must still be checked separately for each edition.

Where summary hierarchy routes fail, the complete pipeline also tries parent codes
verified in the same edition's dated meeting reports. The fallback source URL and
requested year are retained in request context. This supplies a collection route,
not a year assignment to summary counts. No parent totals are invented for those
recovered requests.

Each successful response is saved atomically and reused on resume. Failed or damaged
captures are retried; HTTP errors and HTML error pages never become empty data.
National collection uses 16 workers, with one session per thread and edition.
Eight retries are the national default, with exponential backoff and server
`Retry-After` handling for throttling and temporary server errors.

Those retries cover one URL for seconds. The portal has also gone down for hours,
with its load balancer answering every request `503 No available server`; at 16
workers that turns a whole queue into failures within minutes. The queue therefore
watches each edition for consecutive connection or 5xx failures with no answer
in between, because the archives have been down while the live report kept
answering. After three times the worker count it returns those requests to the
queue, pauses that edition, and probes it with one request after 60 seconds,
doubling to 30 minutes. The first answer of any kind resumes it. After 24 hours
of waiting it gives up and records failures as before; `collect-feedback
--outage-limit 0` records them at once. A few routes return 503 permanently; if
only those remain, a run waits out that limit once before finishing.

A facilitator link whose page has no form is a confirmed miss, not a failure. It is
kept as `form_absent` and not requested again on resume; about one request in six
is of this kind, and retrying them cost more requests than the remaining work.
TLS verification remains enabled. Use a new output directory for a fresh snapshot:
resume deliberately retains the first successful response for each URL.

## Usage

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/).

```sh
uv sync --frozen --group dev
uv run gs-meetings collect-all --root data
```

This runs the summary, dated-meeting and facilitator-report stages, retries failed
requests, and exports the available data with explicit source-error manifests.
`pipeline-progress.json` records its current stage. Its `complete` flag means the
queued work and exports finished; consult the individual manifests for geographic
coverage. Source failures produce a nonzero exit code even when valid deliverables
have been written. With less than 2 GiB free, collection stops before scheduling
more requests and preserves the checkpoint.

Each stage can also be run separately:

```sh
uv run gs-meetings collect --root data/national
uv run gs-meetings export --root data/national
uv run gs-meetings collect-meetings --root data/meetings
uv run gs-meetings export-meetings --root data/meetings
uv run gs-meetings collect-feedback --meetings-root data/meetings --root data/feedback
uv run gs-meetings export-feedback --root data/feedback
```

`collect` traverses all five editions and checkpoints each completed request in
SQLite. Repeat it to retry failures or resume an interrupted run. Read
`collection-progress.json` for counts and unresolved errors. `--workers` controls
concurrency; `--max-requests` limits new requests in an invocation. Incomplete
queues produce a nonzero exit code. `export` reads saved responses without network
access and refuses to export a queue with pending or failed requests. A completed
queue can still contain empty source responses; those remain explicit coverage gaps.

`collect-meetings` traverses the four selectable financial years and the four
archives, using four workers and two retries by default. It includes the archived
Gram Sabha (`S`) and Gram Panchayat meeting (`M`) selectors where available; the
current report also distinguishes district (`Z`), block (`B`) and GP (`G`) scopes.
Keep those categories separate when analyzing participation. Unknown child
hierarchies are retained in the manifest while valid sibling routes continue.

After retrying persistent source failures, each export command accepts
`--allow-source-errors`. This writes the available records with every failed URL
listed in the manifest; it never treats them as empty data or a successful request.
Pending and running requests still prevent export. Successful request coverage
and complete geographic coverage are different claims. The feedback export needs
the flag only for transport failures; the portal's stable no-form response is an
exported outcome (see "Coverage and interpretation"), not a source error.

Exported tables are deposited on Zenodo in two steps, because a published
version cannot be changed:

```sh
uv run gs-meetings data-card --root data
uv run gs-meetings upload --root data --sandbox
uv run gs-meetings upload --root data
uv run gs-meetings upload --root data --publish
uv run gs-meetings upload --root data --new-version
```

`data-card` writes `data/deposit/README_DATA.md` from the stages' manifests
(files and row counts, capture window, rows by edition and year, feedback
outcomes, error counts, and the manifests' own caveats) and copies `SCHEMA.md`
beside it, so the deposit's description cannot drift from the tables. It stages
the same Parquet split that `upload` performs, so the card names the parts
before the first upload.

`upload` creates a draft deposition the first time and records its ID in
`data/zenodo.json` (`data/zenodo-sandbox.json` with `--sandbox`) before uploading
anything, so an interrupted run resumes into the same draft. Later runs reuse the
draft, replace files whose checksum changed, and skip the rest. Files removed
locally stay in the draft; delete them on Zenodo before publishing. A Parquet
file over 50 MiB is uploaded as numbered parts (`meetings-meetings-01.parquet`,
`-02`, ...) that share its schema, because Zenodo's proxy drops a single
upload that is large or runs for long; read the parts together to rebuild the
table. When a table that was deposited whole is later deposited as parts, or
its part count changes, the superseded files are removed from the draft. A
dropped upload is retried from the start of the file. Every non-empty
`*/tables/*` file is uploaded with its stage as a prefix, and files under
`data/deposit/` (such as a copy of `SCHEMA.md`) are uploaded as they are;
dotfiles, empty files and partial writes are skipped. The token comes from `ZENODO_TOKEN`
(`ZENODO_SANDBOX_TOKEN` with `--sandbox`) or from `[zenodo] api_token` in
`~/.config/zenodo.ini`. The record's version is the installed package version.
`--publish` is the irreversible step. Once a version is published, `--new-version`
opens a new draft that inherits its files; the next runs add or replace files in
that draft, and `--publish` releases it under a new version DOI while the concept
DOI keeps resolving to the newest version.

Feedback collection can begin while dated listings are downloading. Repeat it
after the dated stage finishes to add the remaining reports. Feedback export checks
that all completed dated listings have been processed. In the 2018 archive, a
feedback URL identifies a GP without a date; the export checks the report's actual
date against every linked meeting. Repeated links or mismatched dates/types require
attention before joining attendance to a meeting table.

### Report photos

Facilitator reports usually link one or two photos: the Gram Sabha and, often, the
public information board. `collect-all` does not download them. The photo stage is
separate because the full set is large. In September 2026, a sample of 6,000 stored
archive reports linked 1.64 photos each, and 30 downloaded photos averaged 61 KB.
At those rates, roughly two million valid reports would link about 3.3 million
photos, or about 200 GB. Queuing parses each completed report once, at about 30 ms
of CPU per report; reruns skip reports already queued. Set `--seed-workers` to the
cores available.

```sh
uv run gs-meetings collect-images --feedback-root data/feedback --root data/images --dry-run
uv run gs-meetings collect-images --feedback-root data/feedback --root data/images --max-requests 50
uv run gs-meetings collect-images --feedback-root data/feedback --root data/images
uv run gs-meetings export-images --root data/images
```

`--dry-run` queues every photo referenced by the completed reports and writes
`image-plan.json` with counts by edition, without contacting the portal. Rerun
`--dry-run` after a pilot to project the remaining download from the mean size so
far; collection itself does not update the plan.
Collection stores each distinct photo once under `objects/`, named by the SHA-256 of
its bytes, so a photo reused across reports takes no extra space. A response that
does not decode as a complete JPEG, PNG or GIF, such as the portal's HTML error
page, is a failed request. Rerun the command to retry failures and to queue reports
completed since the last run. A hard kill can leave `.part` files under `objects/`;
they are never referenced and can be deleted. `export-images` refuses to run while
collection holds the lock. It writes `images.parquet`, one row per photo URL with its
status, hash, size, dimensions and file path, and `image_refs.parquet`, one row per
photo on each report with its caption. `manifest.json` is written last; without it,
the tables are not a finished export.

For a selected state or district:

```sh
uv run gs-meetings list --state 6 --district 58 --root data/ambala-current
uv run gs-meetings fetch --root data/ambala-current
uv run gs-meetings parse --root data/ambala-current
```

This enumerates Haryana's Ambala district panchayat, fetches its GP reports and
creates `frame.parquet` and `records.parquet`, with separate frame/fetch manifests.
Omit `--district` to enumerate the selected state. `fetch --limit 2`
limits the invocation to the first two frame units, including already cached units.
Run without that limit to finish the frame. Each stage is safe to repeat in the same
directory. A failed request makes `fetch` exit nonzero; incomplete or empty units
make `parse` exit nonzero while retaining any valid partial output and its manifest.

For an archive, pass the same `--edition` to both network stages and use a separate
directory, for example `--edition PPC2018 --root data/ambala-2018`. The parser reads
only saved files and does not access the network.

```sh
make ci
```

## Citation

Cite the Ministry of Panchayati Raj's report URL, edition and capture date for the
data, and [CITATION.cff](CITATION.cff) for this software. Cite the tables by the
concept DOI [10.5281/zenodo.22772026](https://doi.org/10.5281/zenodo.22772026),
which resolves to the newest version. Version 0.4.0, with the facilitator reports,
is [10.5281/zenodo.22832523](https://doi.org/10.5281/zenodo.22832523); the
2026-09-16 version without them is
[10.5281/zenodo.22772027](https://doi.org/10.5281/zenodo.22772027).
The original source notes remain available at commit
[`3d95a90`](https://github.com/in-rolls/gs_meetings/tree/3d95a90).

## License

The code is available under the [MIT License](LICENSE). Government responses retain
their source attribution; the code license does not assign a license to those records.

## Maintenance

This is a point-in-time data collection; see the [shared maintenance policy](https://github.com/soodoku/data-repos#maintenance-policy). Run the affected parser tests when code changes and the relevant data validators when inputs or outputs change. Full-data checks and publication are explicit operations. Routine edits do not require hosted CI, Docker, a Python-version matrix, Preen or pre-commit.
