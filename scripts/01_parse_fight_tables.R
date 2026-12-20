# Read the four tables from cached pages for fights in the enriched snapshot.
# Round zero denotes the published fight total in this intermediate file.
suppressPackageStartupMessages({
  library(xml2)
  library(dplyr)
  library(readr)
  library(here)
})

general <- c("fighter", "kd", "sig", "sig_pct", "total", "td", "td_pct", "sub", "rev", "ctrl")
categories <- c("head", "body", "leg", "distance", "clinch", "ground")
breakdown <- c("fighter", "sig", "sig_pct", categories)

read_table <- function(table, columns, by_round) {
  rows <- xml_find_all(table, ".//tr[td]")
  labels <- xml_text(xml_find_all(table, ".//th[@colspan]"), trim = TRUE)
  rounds <- if (by_round) as.integer(sub("^Round +", "", labels)) else 0L
  stopifnot(length(rows) > 0, length(rows) == length(rounds), !anyNA(rounds),
            !anyDuplicated(rounds), !by_round || all(rounds > 0))

  fields <- length(columns)
  cells <- xml_find_all(rows, "./td")
  values <- xml_find_all(cells, "./p")
  stopifnot(length(cells) == length(rows) * fields,
            all(xml_length(rows) == fields), all(xml_length(cells) == 2L),
            length(values) == 2L * length(cells))
  # Within each source row the two fighters alternate for each statistic.
  paired <- matrix(xml_text(values, trim = TRUE), ncol = 2L, byrow = TRUE)
  sides <- lapply(1:2, function(side) {
    data <- as.data.frame(matrix(paired[, side], ncol = fields, byrow = TRUE))
    names(data) <- columns
    data$round <- rounds
    links <- xml_find_first(rows, sprintf("./td[1]/p[%d]/a", side))
    data$fighter_id <- sub("^.*/fighter-details/", "", xml_attr(links, "href"))
    stopifnot(all(grepl("^[[:xdigit:]]{16}$", data$fighter_id)), !anyNA(data$fighter_id))
    data
  })
  bind_rows(sides)
}

parse_statistics <- function(path) {
  tables <- xml_find_all(read_html(path), "//table")
  stopifnot(length(tables) == 4L)
  totals <- bind_rows(read_table(tables[[1]], general, FALSE),
                      read_table(tables[[2]], general, TRUE))
  strikes <- bind_rows(read_table(tables[[3]], breakdown, FALSE),
                       read_table(tables[[4]], breakdown, TRUE))
  key <- c("fighter_id", "round")
  matched <- match(paste(totals$fighter_id, totals$round), paste(strikes$fighter_id, strikes$round))
  stopifnot(nrow(totals) == nrow(strikes), !anyDuplicated(totals[key]),
            !anyNA(matched), !anyDuplicated(matched),
            identical(totals$sig, strikes$sig[matched]))
  bind_cols(totals, strikes[matched, categories])
}

raw_dir <- here("data", "raw")
output <- file.path(raw_dir, "fight_statistics.csv")
manifest <- read_csv(file.path(raw_dir, "fights_manifest.csv"), show_col_types = FALSE,
                     col_types = cols(.default = col_character()))
eligible <- read_csv(file.path(raw_dir, "fight_data_raw_enriched.csv"),
                     col_select = fight_id, col_types = cols(fight_id = col_character()))
queue <- inner_join(eligible, manifest, by = "fight_id", relationship = "one-to-one")
stopifnot(nrow(queue) == nrow(eligible))
previous <- tibble()
if (file.exists(output) && !("--reparse-cache" %in% commandArgs(TRUE))) {
  previous <- read_csv(output, col_types = cols(.default = col_character(), round = col_integer()))
  queue <- anti_join(queue, distinct(previous, fight_id, fetched_at), by = c("fight_id", "fetched_at"))
}
message("Cached fights to extract: ", nrow(queue))
if (nrow(queue)) {
  parsed <- lapply(seq_len(nrow(queue)), function(i) {
    id <- queue$fight_id[i]
    path <- here("cache", "fights", paste0(id, ".html"))
    if (i %% 1000L == 0L) message("Reading cached fight ", i, " of ", nrow(queue))
    result <- tryCatch(parse_statistics(path), error = function(e) {
      stop("Fight ", id, ": ", conditionMessage(e), call. = FALSE)
    })
    result$fight_id <- id
    result$fetched_at <- queue$fetched_at[i]
    result
  })
  if (nrow(previous)) previous <- anti_join(previous, queue, by = "fight_id")
  write_csv(bind_rows(previous, bind_rows(parsed)), output)
}
