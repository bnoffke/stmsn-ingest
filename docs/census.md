# Census data

`stmsn-ingest census` loads ACS estimates, decennial counts, boundaries and a
2010-to-2020 crosswalk for all of Dane County, as configured in
`config/census_datasets.yaml`. Files land at
`census/dane/<dataset>/year=<vintage>/data.parquet`, where `year` is the data
vintage and never the run date.

## Which data answers which question

| Question | Use | Years |
|---|---|---|
| How has this neighborhood changed? | `acs5_tract`, `acs5_block_group` | 2014, 2019, 2024 |
| How is the city changing each year? | `acs1_area` | 2010-2019, 2021 on |
| How did population, race and tenure change, 2010 to 2020? | `decennial_*` | 2010, 2020 |
| What is it like now? | newest `acs5_*` | latest `year` |

## Rules for trends

1. **Compare only 5-year releases that do not overlap.** The 2024 release covers
   2020-2024 and the 2023 release covers 2019-2023, so 80% of their sample is
   shared. 2014, 2019 and 2024 do not overlap. A 2025 release is a "latest"
   snapshot, not a trend point; the next one is 2029.
2. **Do not mix sources on one line.** ACS 5-year values are averages over five
   years, ACS 1-year values over one, and decennial counts are for April 1.
3. **Convert old boundaries first.** 2014 and 2019 use 2010 boundaries (310 block
   groups, 107 tracts); 2024 uses 2020 boundaries (353 and 125).
4. **Check the margin of error.** Margins are at 90% confidence. A change is
   significant when `abs(b - a) / sqrt((moe_a/1.645)^2 + (moe_b/1.645)^2) > 1.645`.
   Block group margins are often too wide for claims about change; prefer tracts
   or groups of tracts.
5. **Adjust dollars for inflation.** Each release is in its final year's dollars.
6. **Join bracketed tables on `label`, not `variable`.** B25034 (year built)
   reuses codes for different brackets across vintages.
7. **The city's own boundary moves.** The Town of Madison joined the city in late
   2022, so part of the citywide growth after that is annexation.

The 2020 decennial counts include deliberate privacy noise, which matters most in
very small areas.

## Converting 2010 boundaries to 2020

`crosswalk_*` holds, for each 2010 area, the share of its count that falls in each
2020 area:

| Dataset | From | To |
|---|---|---|
| `crosswalk_block_group` | 2010 block group | 2020 block group |
| `crosswalk_tract` | 2010 block group | 2020 tract (preferred for tracts) |
| `crosswalk_tract_from_tract` | 2010 tract | 2020 tract, only for tables without block groups (B08201, B17001, B25106, B25119) |

```sql
select x.target_geoid as geoid, a.variable, sum(a.estimate * x.weight_renters) as estimate
from acs5_block_group a
join crosswalk_block_group x on a.geoid = x.source_geoid
where a.year in (2014, 2019) and a.variable = 'B25003_003'
group by all
```

Use the weight that matches what is counted: `weight_population` for people,
`weight_households` for income brackets and vehicles, `weight_owners` and
`weight_renters` for tenure, `weight_housing_units` for structures.

- **Medians, averages and margins of error cannot be converted this way.** For
  income, convert the B19001 brackets and estimate the median from them, or divide
  converted aggregate income (B19025) by converted households. Label it an estimate.
- Weights come from 2010 block counts, split by shared land area where a block was
  divided. A few slivers fall in neighboring counties; those targets are kept so
  weights sum to 1. Slivers coming the other way, into Dane, are not included.
- **Not NHGIS, on purpose.** NHGIS crosswalks are the usual choice, but their terms
  do not allow redistribution without permission and `stmsn-bronze` is
  world-readable. Use them only as a local check:
  `uv run python scripts/compare_nhgis_crosswalk.py <nhgis zip> <local crosswalk parquet>`.

## Splitting block groups across other areas

Districts and plans cut across block groups. `blocks` (2020 shapes) and
`decennial_blocks` for 2020 give the share of each block group's people, households,
owners or renters on each side. This is closer to published city totals than
splitting by land area or by parcel dwelling units, which misses dorms.

## Columns

- **ACS:** `geoid, name, table_id, variable, label, estimate, moe,
  estimate_annotation, moe_annotation`. Census codes for unavailable values
  (such as -666666666) are null, with the annotation kept. A null `moe` with
  annotation `*****` means the value is controlled and has no sampling error.
- **Decennial:** `geoid, name, table_id, variable, label, value`. `variable` is the
  same code in both years (`P5_010`); `label` is the name from the config.
- **Boundaries:** `geoid, name, geography, land_sqm, water_sqm, geometry`, in
  EPSG:8193 and clipped to the shoreline. `blocks` (2020 only) is not clipped.

## API key

The key is stored in Secret Manager as `census-api-key`. Terraform creates the empty
secret; add or replace the value with a hidden prompt:

```bash
read -rs K && printf %s "$K" | gcloud secrets versions add census-api-key \
  --project=madison-municipal-data --data-file=- ; unset K
```

The pipeline reads only `CENSUS_API_KEY` and strips it from errors, logs and load
history. Do not put it in `.env` or the config.

## Adding data

Add a table to `config/census_datasets.yaml`, then rerun with `--force`: loaded
vintages are otherwise skipped. If the table starts later than the series, add it to
`tables_since`. A listed newest vintage that is not out yet is skipped.

From dbt, use `loader: stmsn-ingest.census`, put `crs` and `area` (state, county,
places) in the source's `meta`, and the YAML options in each table's `meta.ingest`
with `jurisdiction: dane`. The source must be named `census`.

## Follow-up in stmsn_dbt

1. Census sources and staging models, with latest-vintage views.
2. Trend tables on 2020 boundaries: converted 2014 and 2019 values, inflation
   adjustment, and a significance flag.
3. A flag for tracts and block groups in Madison, using `places`.
4. In `stmsn-infra`, pass `census-api-key` to the `stmsn-runner` job.
