# Research

Use one directory per research question or related group of questions.
Keep the analysis code, notebooks, and research-specific outputs together.

```text
research/
└── <research-topic>/
    ├── README.md
    ├── analysis.qmd
    ├── scripts/
    └── results/
```

Create files and subdirectories as a project needs them. Use the shared
datasets in [`data/`](../data/README.md) and access them with
`here::here("data", "clean", "fight_data.csv")`, for example.
Record the dataset snapshot (event date and repository commit) used for
each analysis in its notebook or README.

Use the root renv environment and Quarto configuration. Generated results
stay local by default, with curated outputs added to Git deliberately
after checking them for machine-specific paths.
