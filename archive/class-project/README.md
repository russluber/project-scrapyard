# Previous class project

This archive preserves Scrapyard's earlier research on fighting performance
and significant-strike accuracy. Its original directory layout, research
scripts, model datasets, figures, notebooks, and reports are retained within
this directory.

The class project investigated two questions:

1. Which in-fight performance differential metric is the most predictive of winning?
2. What is each fighter's latent probability of landing a significant strike,
   after accounting for gender, weight class, and fight-to-fight randomness?

The repository state before the reorganization was commit
`372676e8232021d1dd7bbf9ef09b64c3746f3894`.

## Research outputs

- [Final report](reports/final/final_report.pdf) and
  [Quarto source](reports/final/final_report.qmd)
- [Exploratory data analysis](eda/eda.Rmd) and
  [rendered EDA](eda/eda.html)
- [Model notebooks](models/) and
  [model-building scripts](scripts/striking_accuracy/)
- [Model datasets](data/model/) and [figures](figs/)

The saved model datasets include `striking_df.{csv,rds}` (significant-strike
accuracy and fighter covariates) and `win_perf_diffs_df.{csv,rds}`
(win outcomes and performance differentials). The local archive also
retains `off_def_striking_df.{csv,rds}` and `win_df.{csv,rds}` from earlier
model versions.

The local archive also preserves the previously ignored notebooks, rendered
drafts, model fits, and R workspace artifacts. Serialized fits and local
runtime state can contain machine-specific paths and remain git-ignored.
Some exploratory notebooks reference fitted models that were already absent
when the archive was created.

## Revisiting the project

Open this directory as a separate working folder with R 4.5.3. Its archived
`DESCRIPTION`, `renv.lock`, `.Rprofile`, and Quarto configuration record
the pre-reorganization environment. Run `renv::restore()` from this folder
to recreate the archived library if needed. The `.here` marker lets the
archived source resolve its original paths within this directory.

CmdStan 2.38.0 was the backend available at the time of archiving.
CmdStan installations are managed separately from renv, so a newer
installation can be selected automatically. When rerunning the archived
models, select the earlier CmdStan installation explicitly.

```r
cmdstanr::set_cmdstan_path(file.path(
  dirname(cmdstanr::cmdstan_path()), "cmdstan-2.38.0"
))
```

If that version is missing, install it with
`cmdstanr::install_cmdstan(version = "2.38.0")`. The archived lockfile
records the older CmdStanR revision. CmdStanR 1.0 changed model compilation
and saved model objects, so use the archived R environment when revisiting
the earlier fits.

The original model datasets have been preserved. A local copy of the clean
fight dataset from the December 12, 2026 snapshot is also available in
`data/clean/fight_data.csv`. This is the pre-reorganization input snapshot.
It may differ from the dataset used for the original class report. In a
fresh clone, the snapshot can be retrieved from the pre-reorganization commit
listed above. The saved report and original model datasets document the
previous analysis without requiring a new render.
