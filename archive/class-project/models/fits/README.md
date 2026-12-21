## Fitted models

The prior-only fit (`fit_prior_acc.rds`) and the full posterior fit
(`fit_acc_model.rds`) are local artifacts. Serialized model objects can
contain machine-specific paths such as temporary Stan files.

Generate both fits from the project root using
[`scripts/striking_accuracy/fit_model.R`](../../scripts/striking_accuracy/fit_model.R)
after building the model datasets. The final report can read existing local
fits from this directory. Keep fitted model artifacts git-ignored unless
their contents have been checked for personal filesystem paths.
