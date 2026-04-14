# Fabric Lakehouse End-to-End Solution

> **A complete Microsoft Fabric Lakehouse solution implementing the Medallion Architecture (Bronze → Silver → Gold) with NYC Taxi data, PySpark ETL, ML predictions, and Power BI reporting.**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Fabric](https://img.shields.io/badge/Microsoft_Fabric-Lakehouse-0078D4)](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-overview)

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Solution Walkthrough](#solution-walkthrough)
  - [Phase 1: Setup](#phase-1-setup)
  - [Phase 2: Bronze Layer — Data Ingestion](#phase-2-bronze-layer--data-ingestion)
  - [Phase 3: Silver Layer — Data Transformation](#phase-3-silver-layer--data-transformation)
  - [Phase 4: Gold Layer — ML Predictions](#phase-4-gold-layer--ml-predictions)
  - [Phase 5: Semantic Model & Power BI Report](#phase-5-semantic-model--power-bi-report)
- [Project Structure](#project-structure)
- [Data Sources](#data-sources)
- [CLI Commands Reference](#cli-commands-reference)
- [Key Learnings](#key-learnings)
- [References](#references)

---

## Overview

This repository captures every step of building a complete end-to-end Lakehouse solution on Microsoft Fabric, from raw data ingestion to ML-powered Power BI dashboards. The solution uses NYC Taxi trip data to demonstrate:

- **Medallion Architecture** (Bronze/Silver/Gold layered data management)
- **PySpark** data cleansing, transformation, and aggregation
- **Machine Learning** (GBT Regressor for trip duration prediction)
- **Power BI** reporting with PBIR format (14 visuals across 3 pages)
- **Fabric CLI** (`fab` + `pbi-cli`) for automated provisioning

### What Gets Built

```
┌─────────────────────────────────────────────────────────────────────┐
│                     Microsoft Fabric Workspace                      │
│                   "urban-innovation-lakehouse"                       │
│                                                                     │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐              │
│  │ bronzerawdata│  │silvercleansed│  │ goldcurated  │              │
│  │  (Lakehouse) │  │  (Lakehouse) │  │  (Lakehouse) │              │
│  │              │  │              │  │              │              │
│  │ green201501  │→ │ *_cleansed   │→ │ greentaxi_   │              │
│  │ green202301  │  │ *_avg_fare   │  │ predicted    │              │
│  │ discounts.csv│  │ *_discounts  │  │              │              │
│  └──────────────┘  └──────────────┘  └──────┬───────┘              │
│                                             │                       │
│                                     ┌───────▼───────┐              │
│                                     │ NYCTaxiTrips  │              │
│                                     │(SemanticModel)│              │
│                                     └───────┬───────┘              │
│                                             │                       │
│                                     ┌───────▼───────┐              │
│                                     │  NYC Taxi     │              │
│                                     │Trip Analysis  │              │
│                                     │   (Report)    │              │
│                                     │ 3 pages, 14   │              │
│                                     │   visuals     │              │
│                                     └───────────────┘              │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Architecture

```mermaid
flowchart TB
    subgraph Sources["📥 Data Sources"]
        S1["NYC TLC Public Data<br/>green_tripdata_2015-01.parquet<br/>(22 MB, ~700K rows)"]
        S2["NYC TLC Public Data<br/>green_tripdata_2023-01.parquet<br/>(1.4 MB, ~55K rows)"]
        S3["Discount CSV<br/>NYC-Taxi-Discounts-Per-Day.csv"]
    end

    subgraph Bronze["🥉 Bronze Layer — bronzerawdata"]
        B1["green201501<br/>(Delta table)"]
        B2["green202301<br/>(Delta table)"]
        B3["Files/<br/>CSV + Parquet"]
    end

    subgraph Silver["🥈 Silver Layer — silvercleansed"]
        SV1["green201501_cleansed"]
        SV2["green202301_cleansed"]
        SV3["green*_avg_fare_per_month_*"]
        SV4["green*_discounts"]
    end

    subgraph Gold["🥇 Gold Layer — goldcurated"]
        G1["greentaxi_predicted<br/>ML predictions + features"]
    end

    subgraph BI["📊 Business Intelligence"]
        SM["NYCTaxiTrips<br/>Semantic Model<br/>4 DAX measures"]
        RPT["NYC Taxi Trip Analysis<br/>3 pages, 14 visuals"]
    end

    S1 -->|"fab copy + table load"| B1
    S2 -->|"fab copy + table load"| B2
    S3 -->|"fab copy"| B3

    B1 -->|"PySpark: filter, dedupe"| SV1
    B2 -->|"PySpark: filter, dedupe"| SV2
    SV1 -->|"groupBy, avg"| SV3
    SV2 -->|"groupBy, avg"| SV3
    SV1 -->|"join discounts"| SV4
    SV2 -->|"join discounts"| SV4

    SV1 -->|"GBT Regressor<br/>train on 2015"| G1
    SV2 -->|"model.transform<br/>predict 2023"| G1

    G1 --> SM
    SM --> RPT

    style Bronze fill:#CD7F32,stroke:#8B4513,color:#fff
    style Silver fill:#C0C0C0,stroke:#808080,color:#000
    style Gold fill:#FFD700,stroke:#DAA520,color:#000
    style BI fill:#E8F4FD,stroke:#0078D4,color:#000
```

---

## Prerequisites

| Requirement | Details |
|-------------|---------|
| **Microsoft Fabric** | Fabric capacity (Trial or F2+) |
| **Fabric CLI** | `pip install ms-fabric-cli` (v1.5+) |
| **pbi-cli** | `pip install pbi-cli-tool` (v3.10+) |
| **Python** | 3.10+ |
| **Azure CLI** | For authentication (`az login`) |

---

## Solution Walkthrough

### Phase 1: Setup

#### 1.1 Authenticate to Fabric
```bash
fab auth login
# Select: Interactive with a web browser
```

#### 1.2 Create Workspace
```bash
fab mkdir "urban-innovation-lakehouse.Workspace" -P "capacityName=<your-capacity>"
```

#### 1.3 Create All Three Lakehouses
```bash
fab mkdir "urban-innovation-lakehouse.Workspace/bronzerawdata.Lakehouse"
fab mkdir "urban-innovation-lakehouse.Workspace/silvercleansed.Lakehouse"
fab mkdir "urban-innovation-lakehouse.Workspace/goldcurated.Lakehouse"
```

---

### Phase 2: Bronze Layer — Data Ingestion

#### 2.1 Download NYC Taxi Data
The original workshop used Azure Blob Storage with SAS tokens. Since those expired, we use the **NYC TLC public data** directly:

```bash
# Download parquet files
Invoke-WebRequest -Uri "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2015-01.parquet" -OutFile "green_tripdata_2015-01.parquet"
Invoke-WebRequest -Uri "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2023-01.parquet" -OutFile "green_tripdata_2023-01.parquet"

# Download discount CSV
Invoke-WebRequest -Uri "https://raw.githubusercontent.com/ekote/Build-Your-First-End-to-End-Lakehouse-Solution/fabcon/exercise-2/NYC-Taxi-Discounts-Per-Day.csv" -OutFile "NYC-Taxi-Discounts-Per-Day.csv"
```

#### 2.2 Upload to Bronze Lakehouse
```bash
fab copy "green_tripdata_2015-01.parquet" "urban-innovation-lakehouse.Workspace/bronzerawdata.Lakehouse/Files/"
fab copy "green_tripdata_2023-01.parquet" "urban-innovation-lakehouse.Workspace/bronzerawdata.Lakehouse/Files/"
fab copy "NYC-Taxi-Discounts-Per-Day.csv" "urban-innovation-lakehouse.Workspace/bronzerawdata.Lakehouse/Files/"
```

#### 2.3 Load Parquet as Delta Tables
```bash
fab table load "urban-innovation-lakehouse.Workspace/bronzerawdata.Lakehouse/Tables/green201501" \
    --file "urban-innovation-lakehouse.Workspace/bronzerawdata.Lakehouse/Files/green_tripdata_2015-01.parquet" \
    --format "format=parquet"

fab table load "urban-innovation-lakehouse.Workspace/bronzerawdata.Lakehouse/Tables/green202301" \
    --file "urban-innovation-lakehouse.Workspace/bronzerawdata.Lakehouse/Files/green_tripdata_2023-01.parquet" \
    --format "format=parquet"
```

#### 2.4 Verify Bronze Layer
```bash
fab ls "urban-innovation-lakehouse.Workspace/bronzerawdata.Lakehouse/Tables"
# Output: green201501, green202301

fab table schema "urban-innovation-lakehouse.Workspace/bronzerawdata.Lakehouse/Tables/green201501"
```

**Bronze Schema (20 columns):**
| Column | Type | Description |
|--------|------|-------------|
| VendorID | long | Taxi vendor |
| lpep_pickup_datetime | timestamp_ntz | Pickup time |
| lpep_dropoff_datetime | timestamp_ntz | Dropoff time |
| passenger_count | long/double | Number of passengers |
| trip_distance | double | Miles traveled |
| fare_amount | double | Base fare |
| tip_amount | double | Tip |
| total_amount | double | Total charge |
| ... | ... | + 12 more columns |

---

### Phase 3: Silver Layer — Data Transformation

#### 3.1 Create and Import Transformation Notebook

The notebook performs:
1. **Data Cleansing** — Filter invalid records (fare > 0, distance > 0, passengers > 0), remove duplicates
2. **Aggregations** — Average fare per month by year
3. **Discount Joins** — Join with discount CSV, calculate final fares

```python
# Cleanse 2015 data
df15 = spark.sql('SELECT * FROM bronzerawdata.green201501') \
    .filter('fare_amount > 0 AND trip_distance > 0 AND passenger_count > 0') \
    .dropDuplicates()
df15.write.mode('overwrite').format('delta') \
    .saveAsTable('silvercleansed.green201501_cleansed')

# Average fare aggregation
agg = df15.withColumn('m', month('lpep_pickup_datetime')) \
    .withColumn('y', year('lpep_pickup_datetime')) \
    .groupBy('y','m') \
    .agg(round(avg('fare_amount'),2).alias('avg_fare'),
         round(avg('trip_distance'),2).alias('avg_dist'),
         round(avg('tip_amount'),2).alias('avg_tip'))
agg.write.mode('overwrite').format('delta') \
    .saveAsTable('silvercleansed.green201501_avg_fare_per_month_2015_01')

# Discount join
dfd = spark.read.option('header','true').option('inferSchema','true') \
    .csv('Files/NYC-Taxi-Discounts-Per-Day.csv')
joined = df15.withColumn('pdate', to_date('lpep_pickup_datetime')) \
    .join(dfd, col('pdate')==dfd['dt'], 'left') \
    .withColumn('discount_amt', 
        when(col('discount').isNotNull(), col('fare_amount')*col('discount')/100)
        .otherwise(lit(0.0))) \
    .withColumn('final_fare', col('fare_amount') - col('discount_amt'))
joined.write.mode('overwrite').format('delta') \
    .saveAsTable('silvercleansed.green201501_discounts')
```

#### 3.2 Import and Run via CLI
```bash
# Import notebook (requires Fabric .Notebook directory format)
fab import "urban-innovation-lakehouse.Workspace/silver-transform.Notebook" \
    -i "notebooks/bronze-to-silver" -f

# Run notebook
fab job run "urban-innovation-lakehouse.Workspace/silver-transform.Notebook" \
    --timeout 900 --polling_interval 30
```

#### 3.3 Silver Tables Produced

| Table | Description | Source |
|-------|-------------|--------|
| `green201501_cleansed` | Cleaned 2015 data | Filtered + deduped |
| `green202301_cleansed` | Cleaned 2023 data | Filtered + deduped |
| `green201501_avg_fare_per_month_2015_01` | Monthly avg fare 2015 | Aggregation |
| `green202301_avg_fare_per_month_2023_01` | Monthly avg fare 2023 | Aggregation |

---

### Phase 4: Gold Layer — ML Predictions

#### 4.1 ML Pipeline

**Model:** Gradient Boosted Trees (GBTRegressor) from PySpark MLlib  
**Training Data:** 2015 cleansed data (20,000 sample rows)  
**Prediction Target:** `trip_duration` (minutes)  
**Features:** `trip_distance`, `fare_amount`, `pickupHour`, `pickupDayOfWeek`, `passenger_count`

```python
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml import Pipeline

# Feature engineering
df_ml = spark.table('silvercleansed.green201501_cleansed') \
    .withColumn('trip_duration', 
        (unix_timestamp('dropoff_ts') - unix_timestamp('pickup_ts'))/60.0) \
    .filter('trip_duration > 1 AND trip_duration < 120') \
    .withColumn('pickupHour', hour('pickup_ts')) \
    .withColumn('pickupDOW', dayofweek('pickup_ts'))

# Pipeline
assembler = VectorAssembler(
    inputCols=['trip_distance','fare_amount','pickupHour','pickupDOW','passenger_count'],
    outputCol='features', handleInvalid='skip')
gbt = GBTRegressor(featuresCol='features', labelCol='trip_duration',
    predictionCol='predictedtrip_duration', maxIter=10, maxDepth=4)
model = Pipeline(stages=[assembler, gbt]).fit(df_ml.limit(20000))

# Apply to 2023 data with enriched features
gold = model.transform(df_2023) \
    .withColumn('timeBins', 
        when(col('pickupHour').between(6,11),'Morning')
        .when(col('pickupHour').between(12,17),'Afternoon')
        .when(col('pickupHour').between(18,22),'Evening')
        .otherwise('Night'))
gold.write.mode('overwrite').format('delta') \
    .saveAsTable('goldcurated.greentaxi_predicted')
```

#### 4.2 Gold Table Schema (15 columns)

| Column | Type | Description |
|--------|------|-------------|
| trip_duration | double | Actual trip duration (minutes) |
| predictedtrip_duration | double | ML-predicted duration |
| pickupHour | integer | Hour of day (0-23) |
| pickupDOW | integer | Day of week (1-7) |
| pickupDate | date | Date of pickup |
| weekDayName | string | Monday, Tuesday, etc. |
| timeBins | string | Morning/Afternoon/Evening/Night |
| fare_amount | double | Base fare |
| tip_amount | double | Tip amount |
| total_amount | double | Total charge |
| ... | ... | + 5 more columns |

---

### Phase 5: Semantic Model & Power BI Report

#### 5.1 Semantic Model — `NYCTaxiTrips`

Created via Power BI REST API with 4 DAX measures:

| Measure | DAX Expression |
|---------|---------------|
| Avg Trip Duration | `AVERAGE(greentaxi_predicted[trip_duration])` |
| Avg Predicted Duration | `AVERAGE(greentaxi_predicted[predictedtrip_duration])` |
| Median Tip | `MEDIAN(greentaxi_predicted[tip_amount])` |
| Avg Fare | `AVERAGE(greentaxi_predicted[fare_amount])` |

**Verification via DAX query:**
```
RowCount: 50,002 | Avg Duration: 13.4 min | Avg Predicted: 18.9 min
```

#### 5.2 Power BI Report — `NYC Taxi Trip Analysis`

Created using `pbi-cli-tool` in PBIR format (3 pages, 14 visuals):

**Page 1 — Trip Analysis** (4 visuals)
- 📅 Date slicer (pickupDate filter)
- 📊 Clustered column chart: Avg duration & predicted duration by time bins
- 📈 Area chart: Duration by weekday
- 📉 Line chart: Duration trend over time

**Page 2 — Duration Predictions** (3 visuals)
- 🔵 Scatter chart: Actual vs predicted trip duration
- 📊 Clustered bar: Predictions by day of week
- 📋 Detail table: Date, distance, fare, durations

**Page 3 — KPI Summary** (7 visuals)
- 💳 4 Card visuals: Median tip, Avg fare, Avg duration, Avg predicted
- 🍩 Donut chart: Total amount by time bins
- 📊 Bar chart: Fare by vendor
- ⏱️ Gauge: Trip distance

```bash
# Scaffold, add pages, visuals, bind data, validate, and import
pbi report create <dir> --name "NYC Taxi Trip Analysis"
pbi report add-page --display-name "Trip Analysis" --name trip_analysis
pbi visual add --page trip_analysis --type slicer --name date_slicer --x 30 --y 30 --width 250 --height 50
pbi visual bind date_slicer --page trip_analysis --field "greentaxi_predicted[pickupDate]"
# ... (14 visuals total)
pbi report validate  # ✅ valid: True, errors: [], files_checked: 20
fab import "workspace/NYC Taxi Trip Analysis.Report" -i <dir> -f
```

---

## Project Structure

```
fabric-lakehouse-end-to-end/
├── README.md                           # This file
├── LICENSE
├── .gitignore
├── data/
│   └── NYC-Taxi-Discounts-Per-Day.csv  # Discount data for joins
├── notebooks/
│   ├── bronze-to-silver/               # Fabric .Notebook format
│   │   ├── .platform
│   │   └── notebook-content.ipynb      # Cleanse + aggregate + discount join
│   └── silver-to-gold/                 # Fabric .Notebook format
│       ├── .platform
│       └── notebook-content.ipynb      # ML training + gold predictions
├── report/
│   ├── NYC Taxi Trip Analysis.pbip     # PBIP project file
│   ├── NYC Taxi Trip Analysis.Report/  # PBIR report definition
│   │   ├── .platform
│   │   ├── definition.pbir
│   │   └── definition/
│   │       ├── report.json
│   │       ├── version.json
│   │       └── pages/                  # 3 pages, 14 visuals
│   └── NYC Taxi Trip Analysis.SemanticModel/
│       ├── .platform
│       ├── definition.pbism
│       └── definition/
│           └── model.tmdl              # TMDL semantic model definition
├── scripts/
│   ├── create_nb.py                    # Generate bronze→silver notebook
│   ├── create_remaining.py             # Generate silver→gold notebook
│   └── create_push_nb.py              # Push data to PBI dataset
└── docs/
    └── images/
```

---

## Data Sources

| Source | URL | Format | Size |
|--------|-----|--------|------|
| NYC Green Taxi 2015 Jan | `https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2015-01.parquet` | Parquet | 22 MB |
| NYC Green Taxi 2023 Jan | `https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2023-01.parquet` | Parquet | 1.4 MB |
| Discount Data | `data/NYC-Taxi-Discounts-Per-Day.csv` | CSV | 56 KB |

> Data provided by [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

---

## CLI Commands Reference

### Fabric CLI (`fab`)
```bash
fab auth login                    # Authenticate
fab mkdir <path>.Workspace        # Create workspace
fab mkdir <path>.Lakehouse        # Create lakehouse
fab copy <local> <fabric-path>    # Upload files
fab table load <table> --file <f> # Load Delta table
fab ls <path>                     # List items
fab job run <notebook> --timeout N # Run notebook
fab export <workspace> -o <dir>   # Export items
fab import <name> -i <dir> -f     # Import items
```

### Power BI CLI (`pbi`)
```bash
pbi report create <dir> --name <n>           # Scaffold report
pbi report add-page --display-name <n>       # Add page
pbi visual add --page <p> --type <t>         # Add visual
pbi visual bind <name> --page <p> --field <f> # Bind data
pbi report validate                          # Validate report
pbi report list-pages                        # List pages
```

---

## Key Learnings

1. **Fabric Notebook Format** — Notebooks require `dependencies.lakehouse` metadata with `known_lakehouses`, `default_lakehouse`, and `default_lakehouse_workspace_id` to resolve table references
2. **Notebook Source Format** — Cell source must be a single string with `\n` (not separate list items without newlines)
3. **Delta Table Loading** — `fab table load` handles Parquet→Delta conversion automatically with V-Order optimization
4. **timestamp_ntz** — Fabric uses `timestamp_ntz` type; cast to `timestamp` before using `unix_timestamp()`
5. **Push Datasets** — For programmatic semantic model population, Power BI Push API works reliably (10K rows per batch)
6. **PBIR Reports** — `pbi-cli-tool` creates reports in PBIR format that can be imported to Fabric via `fab import`

---

## References

- [Microsoft Fabric Lakehouse Overview](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-overview)
- [Fabric CLI Documentation](https://aka.ms/fabric-cli)
- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Build Your First End-to-End Lakehouse Solution (Workshop)](https://github.com/AmishSinhaMS/Build-Your-First-End-to-End-Lakehouse-Solution)
- [PySpark MLlib GBTRegressor](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.regression.GBTRegressor.html)

---

## License

This project is licensed under the [MIT License](LICENSE).
