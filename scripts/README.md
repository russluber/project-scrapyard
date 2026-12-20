# Data Pipeline

A reproducible, incremental pipeline that scrapes [UFCStats](http://ufcstats.com)
and produces the cleaned, analysis-ready fight and fighter datasets.

Rerun it whenever new UFC events have happened — the scrapers are
cache-first and only fetch what's new.

The pipeline has two parts:

- **Core data pipeline (`00`–`02`)** — scrape → clean. General-purpose;
  run by `run_pipeline.R`. This is what you rerun to refresh the data.
- **Research-question steps (`scripts/striking_accuracy/`)** — build model
  datasets and fit the model for the current report. These are specific to
  that research question, so they live in their own subfolder and are
  **not** part of `run_pipeline.R`; run them directly when working on that
  analysis. Future research questions get their own sibling subfolders.

## Requirements

- **R** with the project packages (rvest, dplyr/tidyr/readr/stringr/purrr,
  lubridate; brms for the model-fitting step).
- **A headless browser + `chromote`.** ufcstats.com serves a JavaScript
  anti-bot challenge to plain HTTP clients, so the scrapers (stages 00 and
  01) drive a headless **Chromium-based browser** via the `chromote`
  package to run the challenge and read the rendered page.
  - Install: `install.packages("chromote")`.
  - Needs Chrome or Edge installed. The scrapers auto-detect common
    Chrome/Edge paths; to force a specific one, set the `CHROMOTE_CHROME`
    environment variable to the browser executable.
- The non-scraping steps (`02_clean_fight_data.R` and the
  `striking_accuracy/` scripts) need no browser — they only read local
  files, so `--no-scrape` runs work without chromote.

## Quick start

Refresh the data (scrape + clean), from the project root:

```r
source("scripts/run_pipeline.R")
```

Or from a shell:

```sh
Rscript scripts/run_pipeline.R               # scrape + clean
Rscript scripts/run_pipeline.R --no-scrape   # rebuild clean data from existing raw CSVs
Rscript scripts/run_pipeline.R --reparse-cache # rebuild fight statistics from cached HTML, then clean
```

To build the report's model datasets and fit the model (research-question
specific — run after the data pipeline, not part of it):

```r
source("scripts/striking_accuracy/make_data.R")
source("scripts/striking_accuracy/fit_model.R")   # slow: compiles Stan, runs MCMC
```

## Stages

Each stage reads the previous stage's output and writes its own, so they
can also be run individually in order.

**Core data pipeline** (run by `run_pipeline.R`):

| Script | Does | Output |
|---|---|---|
| `_helpers.R` | Shared scrape/fetch/manifest/parse utilities. Sourced by the scrapers; not run directly. | — |
| `00_scrape_fights.R` | Discover events → fetch/parse event pages → fetch/parse fight pages → join event metadata. | `data/raw/fight_data_raw_enriched.csv` |
| `01_scrape_fighters.R` | Scrape the A–Z fighter directory for physical attributes (height, weight, reach, stance, DOB). Independent of the fight scrape. | `data/raw/fighters_data_raw.csv` |
| `01_parse_fight_tables.R` | Extract fight totals, round totals, and both significant-strike breakdowns from cached fight pages. | `data/raw/fight_statistics.csv` |
| `02_clean_fight_data.R` | Build fighter-level fight and round records, join opponent counts and check totals. | `data/clean/fight_data.csv`, `data/clean/fight_round_data.csv` |
| `run_pipeline.R` | Runs the core pipeline (00–02) end-to-end. | — |

**Research-question steps** — under `scripts/striking_accuracy/`, run
directly (not via `run_pipeline.R`). A new research question gets its own
sibling subfolder rather than more numbered pipeline stages.

| Script | Does | Output |
|---|---|---|
| `striking_accuracy/make_data.R` | Build the two model datasets the current report uses (striking accuracy + win-probability differentials). | `data/model/striking_df.{rds,csv}`, `data/model/win_perf_diffs_df.{rds,csv}` |
| `striking_accuracy/fit_model.R` | Fit + cache the hierarchical Bayesian striking-accuracy model (prior-only and full posterior). **Slow** (compiles Stan, runs MCMC). | `models/fits/fit_prior_acc.rds`, `models/fits/fit_acc_model.rds` |

## How the scrapers stay fast (incremental caching)

Both scrapers are **cache-first and idempotent**:

- Raw HTML is cached under `cache/` (events, fights, fighters).
- A per-page **manifest** in `data/raw/*_manifest.csv` records each page's
  URL, cache path, and fetch/parse status.
- Cache paths in manifests, raw fight records, and parse-error logs are
  relative to the repository (for example, `cache/fights/<fight_id>.html`).
  The scrapers resolve them from the project root at runtime and migrate
  older absolute paths using the page IDs when refreshing the data.
  Logged errors redact absolute Windows and home-directory paths.
- On a rerun, only pages that are **missing or previously failed** are
  fetched, and only pages that are **new or were just refetched** are
  re-parsed.

To force a fully fresh scrape, delete the relevant `cache/` subfolder (or
set `STALE_AFTER_DAYS` in the scraper to a finite number of days).

Because pages are loaded through one headless-browser session (to clear
the JS challenge), fetching is **sequential**, with randomized delays
between requests and retry-with-backoff when the challenge doesn't clear.
The incremental cache is what keeps reruns quick — a routine refresh only
loads the handful of pages from new events.

## Notes

### Fight and round statistics

`data/clean/fight_data.csv` has one row per fighter per fight.
`data/clean/fight_round_data.csv` has one row per fighter per observed round.
Join them on `fight_id` and `fighter_id` for fight metadata. The round number
comes from the published round heading. In the raw statistics CSV only, round
zero identifies the published fight total.

Both clean files include significant strikes landed and thrown by target
(`head`, `body`, `leg`) and position (`distance`, `clinch`, `ground`).
For example, `sig_strikes_body_thrown` counts the fighter's attempts and
`sig_strikes_body_thrown_by_opp` counts the opponent's attempts. Target
and position independently partition the same strikes. The source supplies
no joint target-by-position counts.

A normal refresh extracts newly parsed or refetched fights. Use
`--reparse-cache` to re-extract all four tables for fights in the enriched
raw snapshot using the local fight manifest and HTML cache. Use
`--no-scrape` to regenerate both clean CSVs from the raw CSVs.

The December 12, 2026 snapshot includes 21 historical fight pages whose
cached HTML contains no statistics tables. These fights contribute no rows
to either clean file. The scrape records their IDs in
`data/raw/parse_errors_fights.csv`. Recorded zeros represent observed
counts. Unavailable round control times are stored as `NA`.
In this snapshot 448 fighter-rounds lack a control time. Migrating the
manifests to repository-relative paths recovered the event metadata for two
previously undated fights (`abf5f4d6f777cf7b` and `16523b1bec3cd7b0`).
All included fights now have event dates.

The cleaner compares published fight totals with sums across rounds and
checks the target and position breakdowns at both levels. Differences with
complete counts are recorded in `data/raw/fight_statistics_discrepancies.csv`
with the fight, fighter, round, field and both values. The datasets retain
the published counts.

- The fighter table (`01_`) is built independently and is **not** joined
  into the fight data by default; it's available for analyses that need
  physical attributes (height/reach/stance/age).
- `striking_accuracy/make_data.R` standardizes all four performance
  differentials (significant strikes, knockdowns, takedowns, control time)
  with `scale()`, so RQ1 coefficients are per-1-SD.
- Fitted model objects are generated and stored locally because they can
  embed machine-specific file paths and may exceed GitHub's file-size
  limit. See `models/fits/README.md`.
