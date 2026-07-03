# Data Guide for Analysis Team

## What this is
Malaysia socioeconomic + COVID data (OpenDOSM + MoH), joined into 5 analysis-ready fact tables. Use the **fact tables** for analysis — the `categorized_exports/` files are just convenience slices of the same data.

## Fact Tables (`processed_data/fact_tables/`)

### `fact_state_master.csv`
Keys: `date, year, month, state`
| Prefix | Content |
|---|---|
| `lfs_state_*` | Labour force: employed, unemployed, participation/unemployment rate (quarterly) |
| `hh_income_state_*` | Mean/median monthly household income (annual) |
| `poverty_state_*` | Absolute/hardcore/relative poverty rates (annual) |
| `moh_cases_state_*` | New/recovered/active COVID cases (daily) |
| `moh_deaths_state_*` | COVID deaths (daily) |
| `moh_hospital_*`, `moh_icu_*` | Hospital/ICU bed & admission counts (daily) |
| `moh_vax_state_*` | Vaccination doses, daily & cumulative |
| `moh_checkin_state_*` | MySejahtera check-ins (daily) |

### `fact_msic_division_master.csv`
Keys: `date, year, month, division` (2-digit MSIC code — join to `dim_msic.csv`)
- `wrt_2d_sales/volume` — wholesale & retail trade sales (RM mil) & volume index
- `ipi_2d_index` — industrial production index
- `ppi_2d_index` — producer price index

### `fact_coicop_division_master.csv`
Keys: `date, year, month, state, division` (COICOP code — join to `dim_coicop.csv`)
- `cpi_state_index` — Consumer Price Index by state & spending category (base 2010=100)

### `fact_state_sector_master.csv`
Keys: `date, year, month, state, sector`
- `gdp_state_*` — GDP by state & economic sector (RM mil, constant 2015 prices)

### `fact_demographic_master.csv`
Keys: `date, year, month, state, sex, age`
- `pop_state_population` — population by state, sex, 5-yr age band, ethnicity

## Dimension Tables (`dimension_tables/`)
Use these to decode codes and build relationships in Power BI/Tableau: `dim_state.csv`, `dim_msic.csv` (industry codes), `dim_coicop.csv` (spending category codes).

## How to Use
1. **Start with the fact table** matching your grain of interest (state-level, industry, prices, GDP, or demographics).
2. **Join dimension tables** on `division`/`state` to get readable labels.
3. Need a single slice (e.g. just Selangor, or just division "05")? Grab it pre-filtered from `categorized_exports/by_state/`, `by_msic_division/`, `by_coicop_division/`, or `by_sector/` — filenames follow `{dataset}_{filter}.csv`.
4. Outer joins mean some cells will be `NaN` where a source has no data for that date/state — check for nulls before aggregating.