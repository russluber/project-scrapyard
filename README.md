# Project Scrapyard

> [!IMPORTANT]
> This project is currently under construction. Research questions will evolve as the data and analyses develop.

Project Scrapyard collects UFC fight data and supports research into fighter
performance. The data pipeline produces shared datasets for the individual
research projects in [`research/`](research/README.md).

The previous class project on fight performance and significant-strike
accuracy is preserved in [`archive/class-project/`](archive/class-project/README.md).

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

Research-specific analyses, modeling scripts, and results live within their
respective directories under `research/`.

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
│   └── clean/                  # Analysis-ready datasets
│       ├── fight_data.csv      # One row per fighter per fight
│       └── fight_round_data.csv # One row per fighter per round
│
├── scripts/                    # Data pipeline (see scripts/README.md)
│   ├── README.md               # Pipeline documentation
│   ├── _helpers.R              # Shared scrape/fetch/manifest/parse utilities
│   ├── 00_scrape_fights.R      # Core pipeline: events → fights → enriched raw
│   ├── 01_scrape_fighters.R    # Core pipeline: fighter metadata
│   ├── 01_parse_fight_tables.R # Core pipeline: extract all four fight-page tables
│   ├── 02_clean_fight_data.R   # Core pipeline: clean + reshape fights and rounds
│   └── run_pipeline.R          # Runs the core data pipeline (00–02)
│
├── research/                   # Active research projects (one directory per topic)
│   └── README.md               # Research organization and shared data
│
├── archive/
│   └── class-project/          # Previous research, reports, and archived environment
│
├── notes/                      # Personal project notes (git-ignored)
│
├── .vscode/                    # VS Code workspace configuration and documentation
├── renv/                       # Project package environment
├── renv.lock                   # Pinned R and package versions
├── DESCRIPTION                 # Declared package dependencies
├── _quarto.yml                 # Quarto project configuration
│
├── .gitignore
└── README.md                   # Project overview (this file)
```
