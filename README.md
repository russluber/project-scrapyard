# Project Scrapyard

> [!IMPORTANT]
> This project is currrently under construction. The data pipeline remains the same while the research questions are subject to change.

> [!NOTE]
> Previously, this project investigated two central questions about fighter performance in the [UFC](http://www.ufcstats.com/statistics/events/completed):
> 1.  Which in-fight performance differential metric is the most predictive of winning?
> 2.  What is each fighter's *latent* probability of landing a significant strike, after accounting for gender, weight class, and fight-to-fight randomness?

## Data Pipeline

An incremental pipeline scrapes [UFCStats](http://ufcstats.com) and produces cleaned fighter-fight and fighter-round datasets, along with fighter profiles. Both clean datasets include significant strikes by target and position. Rerun it whenever new UFC events occur — the scrapers are cache-first and only fetch what's new.

``` sh
Rscript scripts/run_pipeline.R               # scrape + clean
Rscript scripts/run_pipeline.R --reparse-cache # rebuild fight and round statistics from cached pages
Rscript scripts/run_pipeline.R --no-scrape   # rebuild clean data from existing raw CSVs
```

``` r
# From the project root — refresh the data (scrape + clean):
source("scripts/run_pipeline.R")
```

The research-question-specific steps (building model datasets and fitting the model) live under `scripts/striking_accuracy/` and are run directly, separate from the core data pipeline.

See [`data/README.md`](data/README.md) for dataset descriptions, keys, coverage, and data-quality notes, and [`scripts/README.md`](scripts/README.md) for full pipeline docs.

## Project Structure

```         
root/
├── cache/                      # Raw scraped HTML (events/fights/fighters; git-ignored)
│
├── data/                       # All datasets
│   ├── README.md               # Dataset inventory, structure, and coverage
│   ├── raw/                    # Scraped data, local manifests, and validation
│   │   ├── fight_data_raw_enriched.csv     # Fight totals + event metadata
│   │   ├── fight_statistics.csv           # All four fight-page tables
│   │   ├── fighters_data_raw.csv          # Fighter profiles
│   │   └── fight_statistics_discrepancies.csv # Reconciliation checks
│   ├── clean/                  # Analysis-ready datasets
│   │   ├── fight_data.csv       # One row per fighter per fight
│   │   └── fight_round_data.csv # One row per fighter per round
│   └── model/                  # Research-specific datasets (.csv and .rds)
│
├── scripts/                    # Pipeline + analysis scripts (see scripts/README.md)
│   ├── README.md               # Pipeline documentation
│   ├── _helpers.R              # Shared scrape/fetch/manifest/parse utilities
│   ├── 00_scrape_fights.R      # Core pipeline: events → fights → enriched raw
│   ├── 01_scrape_fighters.R    # Core pipeline: fighter metadata
│   ├── 01_parse_fight_tables.R # Core pipeline: extract all four fight-page tables
│   ├── 02_clean_fight_data.R   # Core pipeline: clean + reshape fights and rounds
│   ├── run_pipeline.R          # Runs the core data pipeline (00–02)
│   └── striking_accuracy/      # Research-question scripts (run separately)
│       ├── make_data.R         #   Build striking + win-differential datasets
│       └── fit_model.R         #   Fit + cache the Bayesian accuracy model
│
├── eda/                        # Exploratory data analysis
│   └── eda.Rmd
│
├── figs/                       # Generated figures
│
├── models/                     # Model code + saved fits
│   └── fits/                   # Saved brms/Stan fits (.rds)
│
├── notes/                      # Project notes
│
├── reports/                    # Rendered reports
│   ├── midterm/                # Midterm checkpoint report
│   └── final/                  # Final report (the central document)
│
├── .gitignore
└── README.md                   # Project overview (this file)
```
