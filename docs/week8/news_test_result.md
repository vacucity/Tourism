# News forecast test: result

The pre-registered news forecast test ran once on Databricks on 2026-11-28. Its rules are in `news_test_spec.md`. The
spec, `a1_part2_spec.md` and the code that builds the news tables and runs the test were committed together in commit
1, `784147f02be5e55eff67f6426d2a265196498acd` (2026-11-16 09:59 -06:00), before 07 ran on Databricks.

The two models, in short (the spec has the full definitions):
- **B** is A2's B: exp of the mean log visits of the calendar month over the 98 training months, 2015-01 to 2023-12
  without 2020-03 to 2020-12.
- **R** multiplies B by exp(delta x d).
  - d is the park's news coverage of UTC month m - 1, minus the usual level for that calendar month, in units of 100
    URL-rule matches per million GKG records.
  - News coverage is `news_url_per_million`: the park's GDELT matches that pass URL rule R0, per million GKG records of
    the same UTC month.
  - delta is fitted once on the training months.
- Both models are scored on the 21 held-out months, 2024-01 to 2025-09.

## Verdict

**DESCRIPTIVE: R is lower in 2 of 5 parks (YOSE, ZION), 3 needed.** 08 printed:

> VERDICT: DESCRIPTIVE: R lower in 2 of 5 parks, 3 needed
>   news coverage lowers held-out error in 2 of 5 parks; the result is descriptive, not a forecast

**The result is marked below the precision bar.** 08 printed:

> PRECISION: MARKED BELOW THE PRECISION BAR: the URL rule's pooled precision P = 0.5022 is below 0.90, so the whole
> news result is marked below the bar; parks marked below the bar: GRCA, GRSM, YELL, YOSE, ZION; R is lower in 2 of
> them: YOSE, ZION

| Park | delta | SE(delta) | Per 100 matches per million | MAPE B | MAPE R | R lower | Months R lower | Below the precision bar |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |
| GRCA | 0.0415 | 0.0433 | +4.24% | 16.39 | 17.54 | no | 12 of 21 | yes |
| GRSM | -0.1138 | 0.1269 | -10.76% | 12.39 | 12.78 | no | 8 of 21 | yes |
| YELL | -0.0266 | 0.0135 | -2.63% | 16.97 | 17.18 | no | 14 of 21 | yes |
| YOSE | -0.0140 | 0.0240 | -1.39% | 8.19 | 8.08 | yes | 14 of 21 | yes |
| ZION | -0.0756 | 0.0778 | -7.28% | 12.40 | 12.31 | yes | 13 of 21 | yes |

- MAPE is over the 21 held-out months, in percent, rounded to 2 decimals as the pass rule compares it.
- delta and SE(delta) were fitted on the 98 training months (96 term months per park, all 12 calendar months with the
  term). They equal the training-only table in the spec.
- Months R lower: the held-out months in which R's absolute percentage error is lower, both rounded to 2 decimals.
- Below the precision bar: `below_precision_bar` is true in all 55 rows of `news_forecast_summary.csv`.

## What the result rests on

- **Margins.** B minus R is 0.11 MAPE points in YOSE (8.19 against 8.08) and 0.09 in ZION (12.40 against 12.31).
  Without rounding the margins are 0.1061 and 0.0874, and R is higher in GRCA (by 1.1504), GRSM (0.3901) and YELL
  (0.2098). Compared without rounding, the same two parks have the lower MAPE.
- **Training fit.** delta / SE(delta) is 0.96 in GRCA, -0.90 in GRSM, -1.97 in YELL, -0.58 in YOSE and -0.97 in ZION.
  No delta is more than twice its SE.
- **Signs.** delta is above 0 only in GRCA, where R is higher (17.54 against 16.39). In YOSE and ZION delta is below
  0: R lowers B when news coverage is above the usual level of the calendar month. No park has R lower and delta > 0,
  so N5 counts 0 of 5.
- **Effect sizes.** Per 100 URL-rule matches per million GKG records above the usual level of the calendar month, R
  moves B by +4.24% in GRCA, -10.76% in GRSM, -2.63% in YELL, -1.39% in YOSE and -7.28% in ZION.
- **Size of R's change.** Over the 21 held-out months, the absolute difference between R and B averages 0.67% of B
  in YOSE (largest 3.24%) and 0.68% in ZION (largest 2.27%), from `forecast_b` and `forecast_r` in
  `news_forecast_monthly.csv`.
- **YOSE and ZION in the secondary checks.** Both stay lower with the wider closure window (N2) and under all three
  other error measures (N3). By year (N4), ZION is lower only in 2024 and YOSE only in 2025. With all matches instead
  of the URL rule (N1), YOSE stays lower and ZION does not.
- **The precision mark.** It follows `a1_part2_score.json`, as the spec fixes: `pass` is false, so the whole result is
  marked, and `below_bar` is true for all five parks. The mark does not change the verdict.
  - P = 0.5022 counts as 0 the 86 sampled rows that were set to 0 without being read (`a1_part2_result.md`).
  - Over the 114 read rows, P is 0.9004. Those rows are not a random subset of the sample.
  - Neither number is the precision of the matches that pass R0.

## Expected checkpoints

The spec's checkpoints, compared with 08's printout and with the five CSV files in `news_inputs/`.

| Checkpoint | Spec | Run | Matches |
| --- | --- | --- | --- |
| Settings | the values listed under "Secondary checks" | the same values in the SETTINGS block | yes |
| Gate | 660 keys; 20 NULL news cells, all in the 5 rows of 201501 | `GATE PASSED: 660 keys, NULLs only in 2015-01`: 660 rows, 660 distinct keys, full outer join 660 rows, 20 NULL cells in the 5 rows of 201501 | yes |
| `gold_month_gkg` | 132 rows; 373,743 files listed, 373,615 ok, 703,098,249 records | `gold_month_gkg.csv`: the same | yes |
| `gold_park_month_news` | 660 rows; news_all 612,919, news_url 174,604; 20 NULL cells, all in 201501 | `gold_park_month_news.csv`: the same | yes |
| Per park news_all / news_url | GRCA 56,664 / 23,085, GRSM 58,840 / 9,647, YELL 270,675 / 90,045, YOSE 179,127 / 43,088, ZION 47,613 / 8,739 | the same | yes |
| Months with coverage below 0.95 | 12 months, from 201501 (0.0%) to 202506 (45.5%) | the same 12 months and values | yes |
| sha256 of the two 07 files | `e4147632...` and `f1e39aad...` | the same (`check_gdelt_gold.py`: MATCH, on 2026-11-17) | yes |
| Training-only fit | delta, SE(delta), effect, 96 term months, 12 calendar months per park | the same in every park | yes |
| delta against lstsq | 6.7e-15 with pandas 2.2.3 and numpy 2.1.3; 3.2e-15 with pandas 3.0.6 and numpy 2.5.4; tolerance 1e-9 | 3.2e-15 with pandas 2.3.3 and numpy 2.3.4 | yes, within the tolerance |
| Signs and ratios | delta above 0 only in GRCA; no delta more than twice its SE; YELL's ratio, 1.97, the largest | the same | yes |
| N1 and N2 coefficients | 10 pairs of delta and SE | the same 10 pairs (`news_forecast_summary.csv`) | yes |
| N6 coefficients | 5 pairs of delta_otb and SE, 5 of news delta and SE | the same | yes |
| N6 reservation-only R | A2's reservation-only delta equals the committed `a2_forecast_summary.csv` | 08 does not print that delta. Its reservation-only MAPE equals A2's R: GRCA 15.89, GRSM 13.09, YELL 21.93, YOSE 8.06, ZION 10.12 | yes, for the MAPE |
| B | MAPE_B GRCA 16.39, GRSM 12.39, YELL 16.97, YOSE 8.19, ZION 12.40; B's 645 forecasts equal A2's `forecast_b` | the same MAPE_B; `forecast_b` equals A2's in all 645 rows, difference 0 | yes |
| Output shapes | summary 55 rows (primary 5, N1 5, N2 5, N3 15, N4 10, N5 5, N6 10); monthly 645 (train 490, closed 50, held_out 105); inputs 660 | the same | yes |
| `src/a2_forecast.py` sha256 | `fa6960ad...` | `fa6960ad...` | yes |

- The Pre-flight and Silver checkpoints belong to 07, which ran on 2026-11-17 with every gate passing. 08 reads only
  the Gold tables.
- In `news_inputs_park_month.csv`, the four news columns equal `gold_park_month_news.csv`, and `visitors`,
  `otb_complete` and `camping_otb` equal `docs/week8/a2_inputs/a2_inputs_park_month.csv`, in all 660 rows.

## Secondary checks

They are not used for pass/fail. Each row counts the parks where R is lower under the primary tie rule.

| Check | Parks where R is lower | Parks |
| --- | ---: | --- |
| N1 all matches (`news_all_per_million`) | 2 of 5 | YELL, YOSE |
| N2 training also without 2020-03 to 2021-06 | 2 of 5 | YOSE, ZION |
| N3 mean absolute log error | 2 of 5 | YOSE, ZION |
| N3 MAE in visitors | 2 of 5 | YOSE, ZION |
| N3 RMSE of the log error | 2 of 5 | YOSE, ZION |
| N4 2024-01 to 2024-12 | 1 of 5 | ZION |
| N4 2025-01 to 2025-09 | 1 of 5 | YOSE |
| N5 R lower and delta > 0 | 0 of 5 | |
| N6 B against reservations + news | 1 of 5 | ZION |
| N6 reservation-only R against reservations + news | 1 of 5 | YELL |

- N6 ZION: reservations + news has MAPE 10.14, lower than B (12.40) and not lower than reservation-only R (10.12).
- N6 YELL: reservations + news has MAPE 20.91, lower than reservation-only R (21.93) and higher than B (16.97).
- Every value is in `news_inputs/news_forecast_summary.csv`.

## How the run went

1. 2026-11-16 09:59:52 -06:00: commit 1, `784147f`, with `a1_part2_spec.md`, `news_test_spec.md`,
   `src/gdelt_url_rule.py`, `src/gdelt_sample.py`, `src/gdelt_label_page.py`, `src/news_forecast.py`,
   `databricks/notebooks/07_gdelt_news.py`, `databricks/notebooks/08_news_test.py`, `tests/run_notebook_local.py` and
   `tests/check_gdelt_gold.py`. It is on `origin/main`.
2. 2026-11-17: 07 ran on Databricks with every gate passing. Its two CSV files have the sha256 of the local runs, and
   `tests/check_gdelt_gold.py` found both equal to its recomputation (MATCH).
3. 2026-11-19 13:37:44 -06:00: the A1 part 2 result, commit `a00d87d`, with `a1_part2_score.json`. It is on
   `origin/main` and was pulled into the Databricks Git folder.
4. 2026-11-28 21:56:53 UTC (15:56:53 -06:00): 08 ran once with Run all, after 05 and 07. All 15 cells finished; the
   last finished at 21:57:43 UTC. Its export, `news_inputs/08_news_test.html`, holds the same 15 cells as the committed
   notebook, with all of the printed output.
   - It ran under pandas 2.3.3 and numpy 2.3.4.
   - The flags cell printed P = 0.5022, `meets the 0.90 bar: False`, and all five parks below the bar.
   - The gate printed `GATE PASSED: 660 keys, NULLs only in 2015-01`, and the join kept all 660 rows.
   - The three CSV files passed their read-back check: the same columns, rows and NULL counts as the tables.

| File | sha256 printed by 08 | sha256 in commit 1 (`784147f`) | sha256 at HEAD (`a00d87d`) |
| --- | --- | --- | --- |
| `src/news_forecast.py` | `9ca8a0bde81fe3a414c8e29fb0803586f49c6d4c25d684fa8cdae556feec0f51` | the same | the same |
| `src/a2_forecast.py` | `fa6960adfe4533890b158c2804c1a135617af3027abf7dd80d30f1dddd2fb47e` | the same | the same |
| `docs/week8/a1_part2_score.json` | `ae9b1bf62e74725c06f3296add9094b2bbc7150614f05304ec4faacd7ae1296e` | not in commit 1 | the same |
| `databricks/notebooks/08_news_test.py` | not printed; the HTML cells equal the committed notebook | `889f58ca51ff4b8a695cffa329cb13e2e39d8212588daffea665eee53f7d2fae` | the same |

`src/a2_forecast.py` is also unchanged since A2's commit `6fc8f11` (`a2_part2_result.md`). Between commit 1 and HEAD,
the only change under `src/`, `tests/`, `databricks/` and the two specs is the new A2 file `tests/check_a2_rerun.py`.

| Gate step | Evidence |
| --- | --- |
| Gold to the test: precision flags | 08 read the guarded score file and printed its sha256, P and the parks below the bar |
| Gold to the test: 660 keys and the NULLs of 201501 | `GATE PASSED: 660 keys, NULLs only in 2015-01` |
| Gold to the test: the join keeps 660 rows | `news_inputs_park_month: 660 rows, 5 parks, months 201501..202512` |
| `run()` stops | 08 reached the verdict and the secondary checks, which come after all of `run()`'s checks |
| Gold to CSV | 660, 55 and 645 rows, with NULL counts file = table in every column |

## Reproduction

The test was rerun on the laptop from the committed score file and 08's input file, in the project environment
(pandas 3.0.6, numpy 2.5.4), from the repository root:

```
uv run python src/news_forecast.py --park-month docs/week8/news_inputs/news_inputs_park_month.csv --precision-flags docs/week8/a1_part2_score.json --out <folder>
```

- The no-peek guard printed "no-peek check: 120 visitors values from 202401 equal the committed real values"
  and "no-peek check: docs/week8/a1_part2_score.json is committed at HEAD and unchanged, so real visits may be
  used".
- The printed report, from SETTINGS to the N6 coefficients, equals 08's line for line. The version line (pandas
  3.0.6, numpy 2.5.4) and the lines that name the written files differ.
- `news_forecast_summary.csv` (55 rows) and `news_forecast_monthly.csv` (645 rows) have the same columns, rows and
  text cells as 08's files, and NULLs in the same cells. Floats agree within 8.4e-16 relative in the summary and
  4.0e-16 in the monthly file.

## Deviations from the spec

No rule or code changed after commit 1. The deviations are in the files and the environment.

| Spec | What happened | Effect |
| --- | --- | --- |
| "The three CSV files of 08 and the two of 07 are committed under `docs/week8/news_inputs/`" (Run discipline 7) | 08's HTML export, `08_news_test.html`, is committed there too, as A2 committed 06's | It adds 08's code and printed output. The code equals the committed notebook |
| "until that commit the downloaded files are kept outside the repository" (Run discipline 7) | The five CSV files and the HTML were in `docs/week8/news_inputs/`, untracked, before the commit | The rule keeps `gdelt_sample.py draw` and `score` from refusing the working tree. The score was committed in `a00d87d` before 08 ran |
| Expected checkpoints from pandas 2.2.3 / numpy 2.1.3 and pandas 3.0.6 / numpy 2.5.4 | Databricks ran pandas 2.3.3 / numpy 2.3.4 | Every checkpoint holds. The lstsq difference printed 3.2e-15 |

## Files

`docs/week8/news_inputs/` holds the five CSV files that left Databricks, and 08 exported as HTML with its output:

| File | Rows | Bytes | From |
| --- | ---: | ---: | --- |
| `08_news_test.html` | | 98,890 | 08 |
| `gold_month_gkg.csv` | 132 | 7,120 | 07 |
| `gold_park_month_news.csv` | 660 | 44,414 | 07 |
| `news_inputs_park_month.csv` | 660 | 53,057 | 08 |
| `news_forecast_summary.csv` | 55 | 8,074 | 08 |
| `news_forecast_monthly.csv` | 645 | 86,146 | 08 |

- The byte counts of 08's three files equal those 08 printed when it wrote them.
- The CSV files hold counts and shares per month or park-month, NPS visits, camping bookings on the books, forecasts
  and errors. The HTML holds 08's code and its printed output, which is counts and other aggregates. No reservation
  row left Databricks.
