# Development in VS Code

Open the project root in VS Code and install the recommended extensions when prompted. The active environment uses R 4.6.2, Rtools45 (Windows), Quarto 1.7.32 and CmdStan 2.40.0. The earlier R 4.5.3 environment is recorded in [the class-project archive](../archive/class-project/README.md).

## R packages

Scrapyard uses [renv](https://rstudio.github.io/renv/) for its isolated R package library and lockfile, with [pak](https://pak.r-lib.org/) as the package installer. The root `DESCRIPTION` declares direct dependencies and `renv.lock` records their resolved versions (including transitive dependencies).

Open an R terminal using **R: Create R terminal** in VS Code. The project's `.Rprofile` activates renv automatically. Restore the recorded environment when first cloning the repository or after pulling dependency changes.

```r
renv::restore()
renv::status()
```

To add a package, run `pak::pkg_install("package-name", upgrade = FALSE)`, add the package to `Imports` in `DESCRIPTION`, and run `renv::snapshot()` after verifying the change. Commit the manifest and updated lockfile together.

CmdStan and the C++ compiler toolchain are installed separately from the R packages. After restoring the R package library on a new machine, install the tested CmdStan version if it is missing.

```r
cmdstanr::check_cmdstan_toolchain()
cmdstanr::install_cmdstan(version = "2.40.0", cores = 2)
cmdstanr::cmdstan_version()
```

On Windows, use the Rtools version matching your R installation. Scrapyard's package lockfile records the CmdStanR 1.0.0 release, and its project profile selects the CmdStan backend for brms.

## Scripts and notebooks

- Use **Ctrl+Enter** to run selected R code in the interactive R terminal.
- Use Quarto (`.qmd`) for new exploratory notebooks and reports. Workspace settings open `.qmd` and `.Rmd` files in Rmd Notebooks, which provides inline chunk output. Use Quarto to render HTML or PDF reports.
- Existing R Markdown (`.Rmd`) documents can also be edited and rendered. Active research notebooks live under `research/`.
- Render individual documents to keep exploratory and report workflows independent. Quarto runs their R code with the project root as the execution directory.

The R terminal, `Rscript` and Quarto all use the project-local package environment when launched from the project root.
