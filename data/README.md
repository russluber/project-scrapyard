# Data

The datasets in this directory are derived from [UFCStats](http://ufcstats.com).
The core data pipeline produces the raw and clean datasets, while the
research-question scripts produce the model datasets. Cached source HTML
lives locally in `cache/`, and the pipeline is documented in
[`scripts/README.md`](../scripts/README.md).

## Clean datasets

Start with these files for exploratory data analysis and new research questions.

| File | Unit of observation | Contents |
|---|---|---|
| [fight_data.csv](clean/fight_data.csv) | Fighter within a fight | Fight totals, significant strikes by target and position, opponent statistics, derived performance measures, fight outcome, event metadata, and weight class. |
| [fight_round_data.csv](clean/fight_round_data.csv) | Fighter within an observed round of a fight | Round totals, significant strikes by target and position, knockdowns, takedowns, submission attempts, reversals, control time, and opponent statistics. |

Each fight contributes two rows to the fight dataset, and each observed
round contributes two rows to the round dataset. The keys are
`(fight_id, fighter_id)` and `(fight_id, fighter_id, round)`, respectively.
Join the round dataset to the fight dataset on `fight_id` and `fighter_id`
to obtain event dates, fight outcomes, and other fight metadata.
Fighter attributes can be joined from the raw fighter profile dataset on
`fighter_id`, or using `opponent_id` when studying the opponent.

Opponent statistics are included in both datasets for convenience. When
aggregating statistics across fighters, count each fighter's own measures
once. When counting fights or rounds, use the distinct fight or fight-round
identifiers.

### Significant-strike variables

Both clean datasets contain overall significant-strike counts and the
following breakdowns.

| Dimension | Categories |
|---|---|
| Target | `head`, `body`, `leg` |
| Position | `distance`, `clinch`, `ground` |

For each category, `sig_strikes_<category>_landed` is the number of
successful strikes and `sig_strikes_<category>_thrown` is the number
attempted. The corresponding columns ending in `_by_opp` contain the
opponent's counts. Accuracy can be calculated as landed divided by thrown
when the attempted count is positive. Control times are in seconds.

Target and position are two classifications of the same strikes. Each
breakdown should independently sum to the overall significant-strike count.
UFCStats supplies marginal counts for the two dimensions, so the datasets
cannot identify combinations such as head strikes landed at distance.

## Raw datasets

These files preserve the scraped statistics, fighter attributes, and
validation results used to construct the clean datasets.

| File | Unit of observation | Contents |
|---|---|---|
| [fight_data_raw_enriched.csv](raw/fight_data_raw_enriched.csv) | Fight | General fight totals for both competitors in a single row, fight details, and event metadata. |
| [fight_statistics.csv](raw/fight_statistics.csv) | Fighter within a fight or round | Data extracted from all four UFCStats tables, including target and position breakdowns, reported percentages, and fetch timestamps. Round `0` represents the published fight total. Counts such as `12 of 25` retain their source format. |
| [fighters_data_raw.csv](raw/fighters_data_raw.csv) | Fighter profile | Fighter ID, name, profile URL, height in inches, weight in pounds, reach in inches, stance, and date of birth. |
| [fight_statistics_discrepancies.csv](raw/fight_statistics_discrepancies.csv) | Failed reconciliation check | Fight and fighter IDs, round, statistic, check, reported value, and calculated value. An empty file apart from the header indicates that no discrepancies were detected among the values compared. |

Additional local files under `raw/` support incremental scraping and
debugging. They are git-ignored and are regenerated as needed.
Paths in the raw data and scrape manifests are relative to the project root,
such as `cache/fights/<fight_id>.html`. They can be resolved with
`here::here(source_path)` in R.

| File | Purpose |
|---|---|
| `events_manifest.csv` | Event-page URLs, cache locations, fetch timestamps, and parse status. |
| `fights_manifest.csv` | Fight-page URLs, event associations, cache locations, fetch timestamps, and parse status. |
| `fighters_manifest.csv` | Fighter-profile URLs, cache locations, fetch timestamps, and parse status. |
| `event_cards_parsed.csv` | Parsed event names, dates, and locations. |
| `event_fight_map.csv` | Links event IDs to their fight IDs. |
| `fight_data_raw.csv` | General fight totals and fight details before joining event metadata. |
| `parse_errors_*.csv` | Pages that could not be parsed, with the IDs and error messages. These files are present when errors remain. |

## Model datasets

These are inputs to the project's earlier striking-accuracy and
win-probability analyses. The current
[`scripts/striking_accuracy/make_data.R`](../scripts/striking_accuracy/make_data.R)
generates the following files in `model/`, each with one row per qualifying
fighter-fight.

| Files | Contents |
|---|---|
| `striking_df.csv`, `striking_df.rds` | Significant strikes landed and attempted, fighter and opponent IDs, and structural covariates for the accuracy model. |
| `win_perf_diffs_df.csv`, `win_perf_diffs_df.rds` | Fight outcomes, performance differentials, and standardized versions of those differentials for the win-probability model. |

Local copies of `off_def_striking_df.{csv,rds}` and `win_df.{csv,rds}` may
also exist from earlier analyses. These contain offensive/defensive striking
counts and earlier win-model variables, respectively.

Model datasets have their own analysis filters and must be rebuilt
separately when revisiting those analyses. The core pipeline refreshes the
raw and clean datasets.

## Snapshot and data quality

The December 12, 2026 snapshot extends from UFC 1 on November 12, 1993
through UFC 335 (Oliveira vs. Lopes).

| Dataset | Coverage |
|---|---:|
| Enriched raw fights | 9,029 fights |
| Raw fight and round statistics | 60,546 fighter records, including fight totals |
| Clean fights | 18,058 rows, 71 columns |
| Clean rounds | 42,488 rows, 50 columns |
| Fighter profiles | 4,629 profiles |

- Twenty-one historical cached fight pages contain no statistics tables
  and contribute no rows to the clean datasets. Their IDs appear in the
  local `raw/parse_errors_fights.csv` file.
- Two fights previously lacked event dates (`abf5f4d6f777cf7b` and
  `16523b1bec3cd7b0`). Migrating the manifests to repository-relative paths
  recovered their event metadata from the current cache. Both belong to
  UFC – Road to UFC 4.6, August 22, 2025. All included fights now have dates.
- Control time is unavailable for 448 fighter-rounds and is stored as
  `NA` in the round dataset. The fight dataset retains the existing
  fight-level convention of converting certain missing control-time tokens
  to zero. Consult the published values in the raw statistics file when
  distinguishing unavailable control time from recorded zeros.
- The cleaner validates that landed counts do not exceed attempts and
  checks that the significant-strike categories and round statistics
  reconcile with published totals where the compared values are available.
  No discrepancies were found in the December 12 snapshot. The datasets
  retain the published counts.

## Refreshing the data

From the project root, use `Rscript scripts/run_pipeline.R` for a regular
refresh, `Rscript scripts/run_pipeline.R --reparse-cache` to re-extract
statistics from cached fight HTML, or
`Rscript scripts/run_pipeline.R --no-scrape` to rebuild the clean datasets
from the existing raw CSVs. See the
[pipeline documentation](../scripts/README.md) for details.
