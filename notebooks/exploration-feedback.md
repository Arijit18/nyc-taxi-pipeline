# Exploration Notebook Feedback (Final — Phase 1 Complete)

*Last updated: May 23, 2026*

---

## What Was Done Well

- **Systematic column-by-column approach** — documented observations as you went. This is exactly how production DQ discovery works.
- **Data-driven thresholds** — used actual distributions and counts to inform decisions (tip $200, fare $500, distance 100mi) instead of picking arbitrary numbers. Defensible in a review.
- **Schema evolution discovery** — caught that 2025+ files added `cbd_congestion_fee` (19→20 columns). Diagnosed the issue and applied `mergeSchema=true`. This is a real-world problem you'll hit in every long-running pipeline.
- **Vendor inconsistency investigation** — didn't just flag the total_amount mismatch, but dug into *why* (~33% of rows differ because vendors include/exclude surcharges differently). Made a reasoned decision to recompute rather than trust source totals.
- **Nuanced rule categories** — distinguishing DROP vs IMPUTE vs RECOMPUTE vs KEEP based on business logic (disputes as net revenue, missing passenger count ≠ invalid trip, negative fares from refunds).
- **Void trip identification** — composite condition (passenger=0 AND distance=0 AND fare=0) is a smart rule rather than over-aggressive single-field filtering.
- **Tip analysis depth** — investigated negative tips (all on refund rows), tip > fare (97% refunds), and Flex Fare payment_type=0 before concluding the $200 absolute threshold.
- **Component column validation** — checked every surcharge/fee column distribution, confirmed >99.97% valid, set imputation thresholds at the known discrete values.
- **Consolidated DQ rules summary** — final cell documents the complete rule set in one place, organized by rule type.

---

## What Was Addressed (From Earlier Feedback)

These were flagged as gaps earlier and resolved during the session:

| Original Gap | Resolution |
|---|---|
| pickup > dropoff not checked | ✅ Added trip_duration calc, DROP rule for duration < 0 |
| Trip duration outliers | ✅ Checked 0-second and >24hr trips, set 1440min ceiling |
| tip_amount no DQ rule | ✅ Thorough analysis, $200 absolute threshold (217 rows) |
| total_amount consistency | ✅ Computed formula, found 33% mismatch, decided to recompute |

---

## What's Still Missing (Carry Forward to Future Projects)

### 1. Single-pass null count across all columns
Individual columns were checked ad-hoc, but no single cell shows per-column null counts in one shot. In production, this is your first diagnostic after `printSchema()`. One line:
```python
df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns]).show()
```

### 2. Total impact quantification
You know individual rule counts (3,815 negative duration, 682 over 24hr, 4,978 distance > 100, etc.) but never computed the *combined* row loss after all DROP rules. Overlap matters — are the same rows flagged by multiple rules? What's the net drop rate? This number is your SLA input.

### 3. Overlap / correlation between DQ rules
Do rows with impossible trip_distance also have impossible fare_amount? Are negative-duration rows the same as the void trips? Understanding overlap helps you order rules efficiently and set monitoring thresholds.

### 4. DataFrame mutation not cleaned up
`raw_df = raw_df.withColumn('computed_total_fare', ...)` adds a temp column, but the later `raw_df.drop('computed_total_fare')` doesn't reassign — so the column still exists on `raw_df`. Minor in a notebook, but a habit to fix: always `df = df.drop(...)` or use a separate variable for scratch analysis.

### 5. Scratch/iterative cells remain
Multiple tip_amount cells (tip > fare, tip < 0 with fare > 0, tip > 100/200/300/500) tell the *discovery story* but would confuse a reader. In a production notebook, consolidate iterative experiments into one cell with the final conclusion. Keep the exploratory version in a separate `scratch/` folder if you want to preserve the journey.

### 6. `extra` column explored late
`extra` appears in section 18, after it was already used in the total_amount formula (section 11). Ordering exploration to match formula dependencies would make the notebook more readable. Minor, but good habit.

---

## What a Real Project Would Add (Reference for Later Phases)

| Practice | Why It Matters |
|---|---|
| **Automated data profiling** (Great Expectations, ydata-profiling) | Manual exploration doesn't scale past 20 columns. Auto-profiling gives distribution stats, correlations, and missing values in one pass. |
| **DQ rules as config** (YAML/JSON/Great Expectations suite) | Makes rules testable, version-controlled, and reusable across environments. You shouldn't parse a markdown cell to enforce rules. |
| **Row-level lineage tags** | Tag which rule flagged/dropped each row so downstream consumers can query "why was this row quarantined?" |
| **Threshold monitoring / alerting** | If DROP rules remove more than X% of a batch, alert. Today you lose ~0.05% — if next month it's 5%, something changed upstream. |
| **DQ metrics as a Gold table** | Track pass/fail rates per rule over time. Trend analysis catches source system changes before they corrupt analytics. |
| **Parameterized notebooks** | Use Papermill or similar to run exploration across different time slices without editing the notebook. |

---

## Notebook Organization Assessment

### Improved Since Initial Feedback
- ✅ Title and purpose statement added (first markdown cell)
- ✅ Consolidated DQ rules summary at the end
- ✅ Clear section headers for each column group

### Still Applicable
1. **Scratch cells remain** — iterative discovery cells (especially in tip_amount section) should be consolidated for a "final draft" version.
2. **No separation between setup and exploration** — SparkSession config + data loading + analysis in one notebook. Fine for learning, but in production extract session creation to a shared utility.
3. **Empty trailing cell** — last cell is a blank markdown cell. Remove it.

### Suggested Clean Structure (for next project)
```
1. Title + purpose + dataset description (markdown)
2. Setup (SparkSession, data load, schema print)
3. High-level profiling (row count, null summary, describe())
4. Column-by-column deep dives (grouped logically)
5. Cross-column investigations (formula consistency, correlations)
6. Consolidated DQ rules summary (final cell)
```

---

## Lessons Learned (For Your Reference)

1. **Schema evolution is silent** — Spark won't warn you when files have different schemas unless you explicitly use `mergeSchema`. Always check column counts across file partitions.
2. **Don't trust computed totals from source** — vendor systems often compute totals differently. Recomputing from validated components gives you control.
3. **NULL ≠ 0 in surcharge columns** — NULLs come from schema evolution (column didn't exist in older files), not missing data. `coalesce(col, 0)` is the right semantic.
4. **Absolute thresholds > ratio thresholds for tips** — tip > fare ratio breaks down on refund rows. A flat $200 ceiling is simpler and catches the same outliers.
5. **Explore the column BEFORE using it in a formula** — the `extra` column was used in the total_amount recompute before being independently validated. Got lucky it was clean, but order matters.

---
---

# Bronze Ingestion Feedback (Phase 2 Complete)

*Last updated: May 24, 2026*

---

## What Was Done Well

- **File-by-file processing with per-file logging** — each file is an atomic unit of work. If the process crashes mid-run, recovery is clean: check the log, pick up where you left off. This is the correct pattern for batch ingestion.
- **Idempotency via log check** — `if file_name in ingestion_log_data: continue` prevents duplicates on re-runs. Tested and confirmed working.
- **Dict-keyed log for O(1) lookup** — you identified that a list would be slow for search and chose the right structure before being told. Good instinct.
- **Metadata columns added to the data** — `ingestion_timestamp`, `source_file_name`, `record_count` travel with every row. Any downstream consumer can trace provenance.
- **Log written after each successful write** — not batched at the end. If file 15 of 27 crashes, files 1–14 are logged and won't be reprocessed.
- **Row count verification** — compared raw vs Bronze totals as a final sanity check. 100,969,528 == 100,969,528. No data loss.
- **Data preserved as-is** — garbage dates (2002, 2007, 2008, 2009) flow through to Bronze untouched. Correct behavior — Bronze is an insurance policy, not a filter.

---

## Issues Found During Development (Fixed)

These were caught during review iterations — documenting for awareness:

| Issue | Root Cause | Lesson |
|---|---|---|
| `rstrip(".parquet")` mangled filenames | `rstrip` removes *characters* from a set, not a substring | Use `removesuffix()` or `os.path.splitext()` for extension removal |
| Logic inversion in skip check | `not in` instead of `in` | Read the condition out loud: "if file is NOT in the log, skip" — that skips new files |
| `withColumn` with Python values | Spark needs Column expressions, not Python scalars | `F.lit()` bridges Python-land → Spark-land |
| `partitionBy` with expressions | Write API takes column *names* (strings), not `F.year(...)` | Create partition columns first, then reference by name |
| `.append()` on a dict | Dicts use key assignment, not append | Know your data structure's API |
| `datetime` not JSON serializable | `json.dump()` can't handle datetime objects | `.isoformat()` before serializing |
| Missing `continue` after skip | Print said "Skipping" but execution continued | Always verify control flow matches intent |
| `count()` called multiple times | Each `.count()` triggers a full Spark action | Store result in a variable; actions are expensive |

---

## What's Missing vs. a Real Project

### 1. Error handling around the write
If `raw_df.write.parquet(...)` fails (disk full, permissions, Spark executor crash), the code doesn't catch it. The file won't be logged (good — idempotency preserved), but the notebook crashes with no diagnostics. Production code wraps this in try/except, logs the error, and continues to the next file.

### 2. Schema validation at ingestion
You read whatever's in the file and trust it. A real pipeline would validate that the schema matches expectations *before* writing to Bronze. If TLC suddenly adds a column or changes a type, you'd want to know at ingestion, not discover it in Silver.

### 3. File-level checksums or size tracking
The log records row count and timestamp — but not file size or checksum. If a source file gets corrupted or partially downloaded, row count alone won't catch it. `os.path.getsize()` is cheap insurance.

### 4. No summary output at end of run
After processing all files, there's no "Ingestion complete: processed N files, M total rows, K skipped" summary. Helpful for quick validation without reading scrollback.

### 5. Partition columns persist into Bronze schema
`pickup_year` and `pickup_month` are now permanent columns in your Bronze data. In some designs, these are *only* used for partitioning and stripped from the data itself (Spark uses folder names for partition discovery). Not wrong — just a design choice worth being aware of. When you read from Bronze later, those columns will appear alongside your source columns.

### 6. No `spark.stop()` at the end
Minor for notebooks, but in production scripts you'd clean up the SparkSession. For Jupyter it stays alive for the next cell, which is fine.

### 7. Ordering is not guaranteed
`os.listdir()` returns files in arbitrary order. If processing order matters (e.g., for monotonically increasing timestamps in the log), sort the file list explicitly. For this project it doesn't matter — but be aware.

---

## What a Real Project Would Add

| Practice | Why |
|---|---|
| **Retry logic with backoff** | Transient failures (network, executor OOM) shouldn't kill the whole run |
| **Dead letter queue** | Files that fail repeatedly get moved to a quarantine path for investigation |
| **Alerting on row count deviation** | If January usually has 3M rows and this month has 300K, alert before writing |
| **Parallel file ingestion** | Process multiple files concurrently (thread pool or Spark parallelism) for speed |
| **Ingestion log in a database** | JSON on disk works for learning, but doesn't support concurrent writers or queryability |
| **Data catalog registration** | After writing to Bronze, register the table in a catalog (Hive metastore, Unity Catalog, Glue) |
| **Observability** | Structured logging with timestamps, durations per file, and success/failure status |

---

## Spark Concepts Solidified This Phase

- `F.lit()` — Python value → Spark Column expression
- `partitionBy()` — write API uses column names, not expressions; creates folder structure on disk
- `.mode("append")` — adds without destroying existing data; relies on external guard for idempotency
- `.count()` is an **action** — triggers full computation; cache the result
- `withColumn` — adds/replaces columns in a DataFrame; immutable (returns new DF)
- CRC files — Hadoop checksums, auto-generated, invisible to Spark reads

---

## Lessons Learned (Phase 2)

1. **`rstrip` vs `removesuffix`** — know the difference. `rstrip` operates on character sets, `removesuffix` on substrings. This will bite you with any file extension stripping.
2. **Read your skip logic out loud** — "if file not in log, skip" sounds right until you realize it skips unprocessed files. Inversion bugs are silent and devastating.
3. **Actions are expensive** — every `.count()`, `.show()`, `.collect()` triggers a full DAG execution. In a loop, that cost multiplies. Always store results.
4. **Bronze partitions expose your DQ problems** — seeing `pickup_year=2002` in your Bronze folder is *correct* behavior and validates that Silver needs those DROP rules.
5. **Idempotency is a design choice, not a feature** — Spark doesn't give it to you. You build it with log checks + append mode + write-then-record ordering.

---
---

# Silver Transformation Feedback (Phase 3 Complete)

*Last updated: May 24, 2026*

---

## What Was Done Well

- **DQ tagging pattern** — `F.array_compact(F.array(F.when(...)))` evaluates all rules in a single pass. Every row knows exactly which rules it failed. This is a reusable pattern you'll use in every pipeline.
- **Quarantine with full audit trail** — quarantined rows retain the `dq_flags` array, so you can always answer "why was this row rejected?" without re-running the logic.
- **Correct processing order** — DROP tagging → split → IMPUTE → RECOMPUTE. Understood why recompute must come last (depends on imputed values being correct).
- **Chained `.when()` for multi-condition imputation** — mta_tax, congestion_surcharge, airport_fee, cbd_congestion_fee all have NULL + upper/lower bounds handled in one expression chain. Clean and readable.
- **NULL check ordered first** — in chained `.when()` for columns like `congestion_surcharge`, the NULL check comes before the range checks. Correct — if null, the `< -2.5` comparison would return null (not true), potentially falling through to `.otherwise()` and preserving the null.
- **Timestamped report files** — `quality_report_{timestamp}.json` preserves history across runs rather than overwriting. Good for monitoring trends.
- **Variables for counts** — `total_records`, `dropped_records`, `cleaned_records`, `quarantined_records` captured at the right points. No redundant `.count()` calls.
- **Full cleanup at the end** — `spark.stop()` and variable deletion. Shows awareness of resource management.
- **Partition columns added inline at write** — didn't pollute the DataFrame with partition columns unnecessarily. Added them in the write chain only.
- **`mergeSchema` on Bronze read** — handles the `cbd_congestion_fee` evolution issue from exploration.

---

## Issues Found During Development (Fixed)

| Issue | Root Cause | Lesson |
|---|---|---|
| `F.array_remove(..., None)` doesn't remove nulls | SQL equality: `null == null` → null, not true | Use `F.array_compact()` (Spark 3.4+) or `F.filter()` for null removal |
| `array_compact` with extra `None` argument | Leftover from `array_remove` refactor | `array_compact` takes exactly one argument |
| Silver paths pointed to Bronze directory | Copy-paste error on paths | Always verify path constants before running |
| `dropDuplicates()` not reassigned | Same immutability lesson from Phase 1 | Spark DataFrames are immutable — transformations return new DFs |
| Missing `improvement_surcharge` in recompute | Same omission pattern from exploration phase | Use the DQ rules doc as a checklist — don't rely on memory |
| `tip_amount < -200` added without basis | Habit/symmetry, not data-driven | Every rule should trace back to an exploration finding |

---

## What's Missing vs. a Real Project

### 1. No validation after write
You write to Silver and trust it worked. Production pipelines read back and verify: row count matches? Schema correct? No null partition columns? A single `spark.read.parquet(SILVER_CLEANED_DATA_PATH).count()` after the write confirms success.

### 2. Imputation counts not tracked
You know how many rows were quarantined, but not how many values were imputed per column. How many `passenger_count` NULLs got set to 1? How many `congestion_surcharge` outliers got capped? These numbers tell you how much of your "clean" data is synthetic. Add them to the quality report.

### 3. No before/after distribution comparison
After imputation, spot-check that columns still have reasonable distributions. If imputing mta_tax outliers to 0.5 somehow affects 50% of rows, something's wrong. A quick `.describe()` on key columns before vs. after would catch this.

### 4. DQ rules are hardcoded
Each rule is embedded in the notebook as code. If a threshold changes (say tip goes from $200 to $300), you edit the notebook. Production pattern: define rules in a config file (YAML/JSON), read them at runtime. Makes rules testable and auditable independently of the transformation code.

### 5. No handling of "new" DQ issues
Your rules only catch what you found in exploration. What if next month's data has a new pattern (e.g., `trip_distance = -1`)? You'd need monitoring on the Silver output to catch novel anomalies that your existing rules don't cover.

### 6. Quarantine is write-only
You write quarantined data but never analyze it. In production, there would be a process that reviews quarantine periodically: are the same rules firing? Is the volume growing? Can any rows be recovered?

### 7. `dropDuplicates()` before DQ tagging
If a row is duplicated AND has a DQ issue, you're deduplicating it first (keeping one copy) then quarantining it. Arguably, both copies should be quarantined with a "duplicate" flag. Order matters — but for 5 rows in 100M, this is academic.

### 8. No row-level lineage
Individual rows in Silver can't trace back to which Bronze file they came from (you dropped `source_file_name`). If you need to debug a specific row, you'd have to re-join with Bronze. Consider keeping `source_file_name` in Silver or adding a hash-based row ID.

---

## What a Real Project Would Add

| Practice | Why |
|---|---|
| **DQ rules as config** (YAML/JSON) | Separates rule definition from execution. Testable, auditable, version-controlled |
| **Great Expectations or similar** | Framework that auto-generates validation suites and reports |
| **Imputation audit columns** | `_imputed_passenger_count`, `_imputed_mta_tax` flags showing which values were modified |
| **Data contracts** | Schema + quality expectations agreed with upstream. Alert on violation |
| **Quarantine review workflow** | Dashboard or scheduled job that surfaces quarantine trends |
| **Write-audit-publish pattern** | Write to staging → validate → rename to final path. Atomic publish |
| **Incremental processing (Option C)** | Dynamic partition overwrite for efficiency when reprocessing isn't needed |

---

## Notebook Organization Assessment

### What's Good
- ✅ Clear markdown headers separating each logical step
- ✅ Objectives stated upfront
- ✅ Code flows linearly (no jumping back or re-running earlier cells)
- ✅ Cleanup cell at the end
- ✅ Comments on each imputation cell stating the rule being applied

### Could Improve
1. **Imputation cells are repetitive** — 7 cells with nearly identical structure. In production, you'd define rules as a list of dicts and loop. For a learning notebook, explicitness is fine — but note the DRY violation for future reference.
2. **No output validation cell** — after writes, add a cell that reads back from Silver and prints schema + count. Confirms the write succeeded.
3. **Quality report path inconsistency** — Bronze uses `/data/nyc-taxi/metadata/`, Silver uses `/data/nyc-taxi/silver/metadata/`. Pick one metadata location or be intentional about why they differ.

---

## Spark Concepts Solidified This Phase

- `F.array_compact()` — removes nulls from arrays (Spark 3.4+)
- `F.array()` + `F.when()` — build conditional arrays for multi-rule evaluation in one pass
- `F.size()` — get array length for filtering
- `F.explode()` — unpack array into rows for aggregation
- `.collect()` — brings distributed data to driver (use sparingly, only for small results)
- Chained `.when().when().otherwise()` — Spark's CASE WHEN equivalent
- `partitionBy` in write chain — add columns inline without persisting them in the DataFrame
- `mode("overwrite")` — safe for full-reprocess strategy

---

## Lessons Learned (Phase 3)

1. **`array_remove` can't remove nulls** — SQL null semantics mean `null == null` is not true. Use `array_compact` or `filter`. This is a common Spark gotcha.
2. **Immutability lesson repeats** — you made the same `df.dropDuplicates()` (no reassign) mistake from Phase 1. The pattern: any Spark transformation returns a NEW DataFrame. Build muscle memory for `df = df.transform(...)`.
3. **Missing formula component (again)** — `improvement_surcharge` was forgotten in recompute, same pattern as `extra` in Phase 1. Use your DQ rules document as a literal checklist when implementing.
4. **Rules should be data-driven, not habitual** — adding `tip_amount < -200` "by symmetry" without exploration evidence. Every rule needs a traced justification.
5. **`F.lit()` is the bridge** — by Phase 3, this is automatic. Python values → `F.lit()`. Column references → `F.col()`. Expressions → compose with functions.
