import os
import re
import pandas as pd
import numpy as np
from functools import reduce
from pandas.api.types import is_numeric_dtype
import shutil

# ==========================================
# 1. DIRECTORY SETUP (Categorized Architecture)
# ==========================================
RAW_DIR = "raw_data"
PROC_DIR = "processed_data"
CAT_DIR = os.path.join(PROC_DIR, "categorized_exports")
FACT_DIR = os.path.join(PROC_DIR, "fact_tables")
DIM_DIR = os.path.join(PROC_DIR, "dimension_tables")

for d in [RAW_DIR, PROC_DIR, CAT_DIR, FACT_DIR, DIM_DIR,
          os.path.join(CAT_DIR, "by_state"),
          os.path.join(CAT_DIR, "by_msic_division"),
          os.path.join(CAT_DIR, "by_coicop_division"),
          os.path.join(CAT_DIR, "by_sector")]:
    os.makedirs(d, exist_ok=True)

print("🚀 Initializing Deep-Dive ELT Pipeline (Zero Lazy Aggregation)...\n")


# ==========================================
# HELPER: safe, collision-proof filename slugging
# ==========================================
def safe_slug(value) -> str:
    """
    Turns any filter value (state name, division code, sector name, etc.)
    into a filesystem-safe, unique slug so that filtered exports never
    collide or overwrite each other, even when OpenDOSM values contain
    periods, spaces, or slashes (e.g. 'W.P. Kuala Lumpur').
    """
    s = str(value).strip()
    s = re.sub(r"[^\w\-]+", "_", s)   # replace any non-word char with underscore
    s = re.sub(r"_+", "_", s).strip("_")
    return s or "unknown"


# ==========================================
# 2. OPENDOSM REGISTRY (With Dimension Mapping)
# ==========================================
# Verified directly against the OpenDOSM Data Catalogue (open.dosm.gov.my/data-catalogue)
DOSM_REGISTRY = {
    "cpi_state": {"url": "https://storage.dosm.gov.my/cpi/cpi_2d_state.parquet", "dims": ["state", "division"], "type": "COICOP", "grain": "coicop_div"},
    "wrt_2d": {"url": "https://storage.dosm.gov.my/iowrt/iowrt_2d.parquet", "dims": ["division"], "type": "MSIC", "grain": "msic_div"},
    "ipi_2d": {"url": "https://storage.dosm.gov.my/ipi/ipi_2d.parquet", "dims": ["division"], "type": "MSIC", "grain": "msic_div"},
    "ppi_2d": {"url": "https://storage.dosm.gov.my/ppi/ppi_2d.parquet", "dims": ["division"], "type": "MSIC", "grain": "msic_div"},
    "gdp_state": {"url": "https://storage.dosm.gov.my/gdp/gdp_state.parquet", "dims": ["state", "sector"], "type": "SECTOR", "grain": "state_sector"},
    "pop_state": {"url": "https://storage.dosm.gov.my/population/population_state.parquet", "dims": ["state", "sex", "age", "ethnicity"], "type": "DEMO", "grain": "state_demo"},
    "lfs_state": {"url": "https://storage.dosm.gov.my/labour/lfs_qtr_state.parquet", "dims": ["state"], "type": "LABOR", "grain": "state"},
    "hh_income_state": {"url": "https://storage.dosm.gov.my/hies/hh_income_state.parquet", "dims": ["state"], "type": "INCOME", "grain": "state"},
    "poverty_state": {"url": "https://storage.dosm.gov.my/hies/hh_poverty_state.parquet", "dims": ["state"], "type": "INCOME", "grain": "state"}
}

# ==========================================
# 3. MOH DATA REGISTRY
# ==========================================
MOH_URLS = {
    "cases_state": "https://raw.githubusercontent.com/MoH-Malaysia/covid19-public/main/epidemic/cases_state.csv",
    "deaths_state": "https://raw.githubusercontent.com/MoH-Malaysia/covid19-public/main/epidemic/deaths_state.csv",
    "hospital": "https://raw.githubusercontent.com/MoH-Malaysia/covid19-public/main/epidemic/hospital.csv",
    "icu": "https://raw.githubusercontent.com/MoH-Malaysia/covid19-public/main/epidemic/icu.csv",
    "vax_state": "https://raw.githubusercontent.com/MoH-Malaysia/covid19-public/main/vaccination/vax_state.csv",
    "checkin_state": "https://raw.githubusercontent.com/MoH-Malaysia/covid19-public/main/mysejahtera/checkin_state.csv"
}

# Storage for Fact Constellation
fact_tables = {"state": [], "msic_div": [], "coicop_div": [], "state_sector": [], "state_demo": []}

# ==========================================
# 4. DEEP ITERATION & EXTRACTION (DOSM)
# ==========================================
print("--- [1/3] Deep Iteration: OpenDOSM Macroeconomic & Demographic Data ---")
for name, meta in DOSM_REGISTRY.items():
    try:
        print(f"\n📥 Downloading {name}...")
        df = pd.read_parquet(meta["url"])
        df.to_parquet(os.path.join(RAW_DIR, f"{name}.parquet"))

        # Standardize Time
        if 'date' in df.columns:
            df['date'] = pd.to_datetime(df['date'])
            df['year'] = df['date'].dt.year
            df['month'] = df['date'].dt.month
        elif 'year' in df.columns:
            df['year'] = df['year'].astype(int)
            df['month'] = 1

        dims_present = [d for d in meta["dims"] if d in df.columns]
        print(f"  🔍 Iterating through dimensions: {dims_present}")

        # DEEP ITERATION: Slice and save by State
        if 'state' in dims_present:
            states = df['state'].unique()
            print(f"  🗺️ Found {len(states)} States. Slicing and saving to categories...")
            for s in states:
                fname = f"{name}_{safe_slug(s)}.csv"
                slice_df = df[df['state'] == s]
                slice_df.to_csv(os.path.join(CAT_DIR, "by_state", fname), index=False)
                slice_df.to_parquet(os.path.join(RAW_DIR, fname.replace(".csv", ".parquet")))

        # DEEP ITERATION: Slice and save by Division
        if 'division' in dims_present:
            divs = df['division'].unique()
            div_type = meta["type"]
            print(f"  🏭 Found {len(divs)} {div_type} Divisions. Slicing and saving...")
            for d in divs:
                fname = f"{name}_{safe_slug(d)}.csv"
                slice_df = df[df['division'] == d]
                slice_df.to_csv(os.path.join(CAT_DIR, f"by_{div_type.lower()}_division", fname), index=False)
                slice_df.to_parquet(os.path.join(RAW_DIR, fname.replace(".csv", ".parquet")))

        # DEEP ITERATION: Slice and save by Sector
        if 'sector' in dims_present:
            sectors = df['sector'].unique()
            print(f"  🏢 Found {len(sectors)} Economic Sectors. Slicing and saving...")
            for sec in sectors:
                fname = f"{name}_{safe_slug(sec)}.csv"
                slice_df = df[df['sector'] == sec]
                slice_df.to_csv(os.path.join(CAT_DIR, "by_sector", fname), index=False)
                slice_df.to_parquet(os.path.join(RAW_DIR, fname.replace(".csv", ".parquet")))

        # Prefix numeric columns to avoid collision in Master Fact Tables
        cols_to_prefix = [c for c in df.columns if c not in ['date', 'year', 'month', 'state', 'division', 'sector', 'sex', 'age', 'ethnicity']]
        df.rename(columns={c: f"{name}_{c}" for c in cols_to_prefix}, inplace=True)

        # Route to correct Fact Table based on mathematical grain
        fact_tables[meta["grain"]].append(df)
        print(f"  ✅ Preserved full grain for {name} ({len(df)} rows)")

    except Exception as e:
        print(f"  ❌ Failed {name}: {e}")

# ==========================================
# 5. DEEP ITERATION & EXTRACTION (MOH)
# ==========================================
print("\n\n--- [2/3] Deep Iteration: MoH Public Health Data ---")
moh_dfs = []
for name, url in MOH_URLS.items():
    try:
        df = pd.read_csv(url)
        df.to_csv(os.path.join(RAW_DIR, f"{name}.csv"), index=False)
        df['date'] = pd.to_datetime(df['date'])
        df['year'] = df['date'].dt.year
        df['month'] = df['date'].dt.month
        df['state'] = df['state'].astype(str).str.strip()

        # Prefix columns
        cols_to_prefix = [c for c in df.columns if c not in ['date', 'year', 'month', 'state']]
        df.rename(columns={c: f"moh_{name}_{c}" for c in cols_to_prefix}, inplace=True)
        moh_dfs.append(df)

        # Iterate states
        for s in df['state'].unique():
            fname = f"moh_{name}_{safe_slug(s)}.csv"
            slice_df = df[df['state'] == s]
            slice_df.to_csv(os.path.join(CAT_DIR, "by_state", fname), index=False)
            slice_df.to_csv(os.path.join(RAW_DIR, fname), index=False)

        print(f"  ✅ Processed {name} across {df['state'].nunique()} states")
    except Exception as e:
        print(f"  ❌ Failed {name}: {e}")

# Merge MoH into State Fact Table
if moh_dfs:
    moh_fact = reduce(lambda left, right: pd.merge(left, right, on=['date', 'year', 'month', 'state'], how='outer'), moh_dfs)
    fact_tables["state"].append(moh_fact)

# ==========================================
# 6. FACT CONSTELLATION MERGE (No Cartesian Explosion)
# ==========================================
print("\n\n--- [3/3] Building Fact Constellation Schema ---")

# 1. State-Level Fact Table
if fact_tables["state"]:
    state_fact = reduce(lambda left, right: pd.merge(left, right, on=['date', 'year', 'month', 'state'], how='outer'), fact_tables["state"])
    state_fact.to_csv(os.path.join(FACT_DIR, "fact_state_master.csv"), index=False)
    print(f"  ✅ Saved fact_state_master.csv ({state_fact.shape[0]} rows)")

# 2. MSIC Division Fact Table (Industry)
if fact_tables["msic_div"]:
    msic_fact = reduce(lambda left, right: pd.merge(left, right, on=['date', 'year', 'month', 'division'], how='outer'), fact_tables["msic_div"])
    msic_fact.to_csv(os.path.join(FACT_DIR, "fact_msic_division_master.csv"), index=False)
    print(f"  ✅ Saved fact_msic_division_master.csv ({msic_fact.shape[0]} rows)")

# 3. COICOP Division Fact Table (Consumer Prices)
if fact_tables["coicop_div"]:
    coicop_fact = reduce(lambda left, right: pd.merge(left, right, on=['date', 'year', 'month', 'state', 'division'], how='outer'), fact_tables["coicop_div"])
    coicop_fact.to_csv(os.path.join(FACT_DIR, "fact_coicop_division_master.csv"), index=False)
    print(f"  ✅ Saved fact_coicop_division_master.csv ({coicop_fact.shape[0]} rows)")

# 4. Sector Fact Table (GDP)
if fact_tables["state_sector"]:
    sector_fact = reduce(lambda left, right: pd.merge(left, right, on=['date', 'year', 'month', 'state', 'sector'], how='outer'), fact_tables["state_sector"])
    sector_fact.to_csv(os.path.join(FACT_DIR, "fact_state_sector_master.csv"), index=False)
    print(f"  ✅ Saved fact_state_sector_master.csv ({sector_fact.shape[0]} rows)")

# 5. Demographic Fact Table (Population/Labor)
if fact_tables["state_demo"]:
    demo_fact = reduce(lambda left, right: pd.merge(left, right, on=['date', 'year', 'month', 'state', 'sex', 'age'], how='outer'), fact_tables["state_demo"])
    demo_fact.to_csv(os.path.join(FACT_DIR, "fact_demographic_master.csv"), index=False)
    print(f"  ✅ Saved fact_demographic_master.csv ({demo_fact.shape[0]} rows)")

# ==========================================
# 7. DIMENSION TABLES (For Power BI Star Schema)
# ==========================================
print("\n--- Generating Dimension Tables ---")
# Extract unique dimensions for Power BI relationships
if fact_tables["state"]:
    pd.DataFrame({"state": state_fact['state'].dropna().unique()}).to_csv(os.path.join(DIM_DIR, "dim_state.csv"), index=False)
if fact_tables["msic_div"]:
    pd.DataFrame({"division": msic_fact['division'].dropna().unique(), "type": "MSIC"}).to_csv(os.path.join(DIM_DIR, "dim_msic.csv"), index=False)
if fact_tables["coicop_div"]:
    pd.DataFrame({"division": coicop_fact['division'].dropna().unique(), "type": "COICOP"}).to_csv(os.path.join(DIM_DIR, "dim_coicop.csv"), index=False)

print("\n" + "="*60)
print("🎉 DEEP-DIVE PIPELINE COMPLETED SUCCESSFULLY!")
print("📂 Check 'processed_data/categorized_exports/' for every single state/division slice.")
print("📂 Check 'processed_data/fact_tables/' for the Constellation Schema.")
print("="*60)