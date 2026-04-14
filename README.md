# Fabric Lakehouse End-to-End Solution

> **A complete Microsoft Fabric Lakehouse solution implementing the Medallion Architecture (Bronze → Silver → Gold) with NYC Taxi data, PySpark ETL, ML predictions, and Power BI reporting.**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Fabric](https://img.shields.io/badge/Microsoft_Fabric-Lakehouse-0078D4)](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-overview)
[![Power BI](https://img.shields.io/badge/Power_BI-Report-F2C811)](https://learn.microsoft.com/en-us/power-bi/)
[![PySpark](https://img.shields.io/badge/PySpark-MLlib-E25A1C)](https://spark.apache.org/docs/latest/ml-guide.html)

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Workspace Inventory](#workspace-inventory)
- [Data Sources](#data-sources)
- [Fabric Items — Detailed Breakdown](#fabric-items--detailed-breakdown)
  - [Lakehouses (3)](#lakehouses-3)
  - [Notebooks (10)](#notebooks-10)
  - [Data Pipeline](#data-pipeline)
  - [Semantic Model](#semantic-model)
  - [Power BI Report](#power-bi-report)
- [Notebook Code — Complete Reference](#notebook-code--complete-reference)
  - [Notebook: Bronze to Silver Transform](#notebook-bronze-to-silver-transform)
  - [Notebook: Silver to Gold ML Pipeline](#notebook-silver-to-gold-ml-pipeline)
- [Power BI Report — Visual Details](#power-bi-report--visual-details)
- [Semantic Model — Measures & Schema](#semantic-model--measures--schema)
- [How to Deploy This Solution](#how-to-deploy-this-solution)
- [Key Learnings & Gotchas](#key-learnings--gotchas)
- [Project Structure](#project-structure)
- [References](#references)

---

## Overview

This repository captures **every detail** of building a complete end-to-end Lakehouse solution on Microsoft Fabric. Using NYC Taxi trip data, we implement:

| Layer | What It Does |
|-------|-------------|
| 🥉 **Bronze** | Raw data ingestion — Parquet files → Delta tables |
| 🥈 **Silver** | Data cleansing, aggregation, discount joins |
| 🥇 **Gold** | ML predictions (trip duration) with enriched features |
| 📊 **BI** | Semantic model + 3-page Power BI report with 14 visuals |

---

## Architecture

```mermaid
flowchart TB
    subgraph Sources["📥 Data Sources"]
        S1["NYC TLC Public Data\ngreen_tripdata_2015-01.parquet\n(22 MB, ~700K rows)"]
        S2["NYC TLC Public Data\ngreen_tripdata_2023-01.parquet\n(1.4 MB, ~55K rows)"]
        S3["Discount CSV\nNYC-Taxi-Discounts-Per-Day.csv"]
    end

    subgraph Bronze["🥉 Bronze Layer — bronzerawdata"]
        B1["green201501\n(Delta table)"]
        B2["green202301\n(Delta table)"]
        B3["Files/\nCSV + Parquet"]
    end

    subgraph Silver["🥈 Silver Layer — silvercleansed"]
        SV1["green201501_cleansed"]
        SV2["green202301_cleansed"]
        SV3["green*_avg_fare_per_month_*"]
        SV4["green*_discounts"]
    end

    subgraph Gold["🥇 Gold Layer — goldcurated"]
        G1["greentaxi_predicted\nML predictions + features"]
    end

    subgraph BI["📊 Business Intelligence"]
        SM["NYCTaxiTrips\nSemantic Model\n4 DAX measures"]
        RPT["NYC Taxi Trip Analysis\n3 pages, 14 visuals"]
    end

    S1 -->|"Ingest + Delta load"| B1
    S2 -->|"Ingest + Delta load"| B2
    S3 -->|"Upload"| B3

    B1 -->|"PySpark: filter, dedupe"| SV1
    B2 -->|"PySpark: filter, dedupe"| SV2
    SV1 -->|"groupBy, avg"| SV3
    SV2 -->|"groupBy, avg"| SV3
    SV1 -->|"join discounts"| SV4
    SV2 -->|"join discounts"| SV4

    SV1 -->|"GBT Regressor\ntrain on 2015"| G1
    SV2 -->|"model.transform\npredict 2023"| G1

    G1 --> SM
    SM --> RPT

    style Bronze fill:#CD7F32,stroke:#8B4513,color:#fff
    style Silver fill:#C0C0C0,stroke:#808080,color:#000
    style Gold fill:#FFD700,stroke:#DAA520,color:#000
    style BI fill:#E8F4FD,stroke:#0078D4,color:#000
```

---

## Workspace Inventory

**Workspace:** `urban-innovation-lakehouse` on `fabriccloud02` capacity (F16)

| # | Item Name | Type | Purpose |
|---|-----------|------|---------|
| 1 | `bronzerawdata` | Lakehouse | Raw data storage — Bronze layer |
| 2 | `silvercleansed` | Lakehouse | Cleansed & aggregated data — Silver layer |
| 3 | `goldcurated` | Lakehouse | ML predictions & features — Gold layer |
| 4 | `bronzerawdata` | SQL Endpoint | SQL analytics for Bronze |
| 5 | `silvercleansed` | SQL Endpoint | SQL analytics for Silver |
| 6 | `goldcurated` | SQL Endpoint | SQL analytics for Gold |
| 7 | `full-etl` | Notebook | Complete Bronze→Silver→Gold pipeline (5 cells) |
| 8 | `etl-remaining` | Notebook | Discount joins + ML + Gold predictions (3 cells) |
| 9 | `silver-cleanse` | Notebook | Silver cleansing only |
| 10 | `etl-step1` | Notebook | Full ETL with schema validation |
| 11 | `lakehouse-etl` | Notebook | Initial ETL attempt |
| 12 | `lakehouse-etl2` | Notebook | Revised ETL with fixed timestamp handling |
| 13 | `create-sm` | Notebook | Semantic model creation via sempy |
| 14 | `push-to-pbi` | Notebook | Push gold data to Power BI dataset |
| 15 | `test-min` | Notebook | Spark connectivity test |
| 16 | `test-read` | Notebook | Bronze table read test |
| 17 | `NYCTaxiTrips` | Semantic Model | 50,002 rows, 4 DAX measures |
| 18 | `NYC Taxi Trip Analysis` | Report | 3 pages, 14 visuals (PBIR format) |
| 19 | `etl-remaining` | ML Experiment | GBT Regressor experiment tracking |

---

## Data Sources

| Source | URL | Format | Size | Rows |
|--------|-----|--------|------|------|
| NYC Green Taxi 2015 Jan | [Download](https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2015-01.parquet) | Parquet | 22 MB | ~700K |
| NYC Green Taxi 2023 Jan | [Download](https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2023-01.parquet) | Parquet | 1.4 MB | ~55K |
| Discount Data | [data/NYC-Taxi-Discounts-Per-Day.csv](data/NYC-Taxi-Discounts-Per-Day.csv) | CSV | 56 KB | ~365 |

> Source: [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

---

## Fabric Items — Detailed Breakdown

### Lakehouses (3)

#### 🥉 `bronzerawdata` — Bronze Layer

**Tables (2):**

| Table | Source | Columns | Key Columns |
|-------|--------|---------|-------------|
| `green201501` | NYC TLC 2015-01 Parquet | 20 | VendorID, lpep_pickup_datetime, lpep_dropoff_datetime, passenger_count, trip_distance, fare_amount, tip_amount, total_amount |
| `green202301` | NYC TLC 2023-01 Parquet | 20 | Same schema (minor type diffs: passenger_count as double in 2023) |

**Files (3):**
- `green_tripdata_2015-01.parquet` — Raw source file
- `green_tripdata_2023-01.parquet` — Raw source file
- `NYC-Taxi-Discounts-Per-Day.csv` — Discount reference data

**Schema (20 columns):**

| Column | Type (2015) | Type (2023) |
|--------|-------------|-------------|
| VendorID | long | long |
| lpep_pickup_datetime | timestamp_ntz | timestamp_ntz |
| lpep_dropoff_datetime | timestamp_ntz | timestamp_ntz |
| store_and_fwd_flag | string | string |
| RatecodeID | long | double |
| PULocationID | long | long |
| DOLocationID | long | long |
| passenger_count | long | double |
| trip_distance | double | double |
| fare_amount | double | double |
| extra | double | double |
| mta_tax | double | double |
| tip_amount | double | double |
| tolls_amount | double | double |
| ehail_fee | integer | integer |
| improvement_surcharge | double | double |
| total_amount | double | double |
| payment_type | long | double |
| trip_type | double | double |
| congestion_surcharge | integer | double |

---

#### 🥈 `silvercleansed` — Silver Layer

**Tables (4–6):**

| Table | Description | Transformation |
|-------|-------------|---------------|
| `green201501_cleansed` | Cleansed 2015 data | Filter: fare > 0, distance > 0, passengers > 0 + dedup |
| `green202301_cleansed` | Cleansed 2023 data | Same filters + dedup |
| `green201501_avg_fare_per_month_2015_01` | Monthly aggregation 2015 | GroupBy year/month → avg(fare, distance, tip) |
| `green202301_avg_fare_per_month_2023_01` | Monthly aggregation 2023 | GroupBy year/month → avg(fare, distance, tip) |
| `green201501_discounts` | 2015 with discounts | Left join with discount CSV → discount_amt, final_fare |
| `green202301_discounts` | 2023 with discounts | Left join with discount CSV → discount_amt, final_fare |

**Aggregation Schema:**

| Column | Type | Description |
|--------|------|-------------|
| y | integer | Year |
| m | integer | Month |
| avg_fare | double | Average fare amount |
| avg_dist | double | Average trip distance |
| avg_tip | double | Average tip amount |

---

#### 🥇 `goldcurated` — Gold Layer

**Table: `greentaxi_predicted` (15 columns, 50,002 rows)**

| Column | Type | Description | Source |
|--------|------|-------------|--------|
| VendorID | long | Taxi vendor ID | Original |
| lpep_pickup_datetime | timestamp_ntz | Pickup time | Original |
| lpep_dropoff_datetime | timestamp_ntz | Dropoff time | Original |
| passenger_count | double | Number of passengers | Original |
| trip_distance | double | Miles traveled | Original |
| fare_amount | double | Base fare ($) | Original |
| tip_amount | double | Tip ($) | Original |
| total_amount | double | Total charge ($) | Original |
| **trip_duration** | **double** | **Actual trip duration (minutes)** | **Computed** |
| **predictedtrip_duration** | **double** | **ML-predicted duration (minutes)** | **GBT Model** |
| **pickupHour** | **integer** | **Hour of day (0-23)** | **Derived** |
| **pickupDOW** | **integer** | **Day of week (1=Sun, 7=Sat)** | **Derived** |
| **pickupDate** | **date** | **Date only** | **Derived** |
| **weekDayName** | **string** | **Monday, Tuesday, etc.** | **Derived** |
| **timeBins** | **string** | **Morning/Afternoon/Evening/Night** | **Derived** |

---

### Notebooks (10)

#### Core ETL Notebooks

| Notebook | Cells | Purpose | Default Lakehouse | Known Lakehouses |
|----------|-------|---------|-------------------|-----------------|
| `full-etl` | 5 | Complete Bronze→Silver→Gold pipeline | bronzerawdata | bronze, silver, gold |
| `etl-remaining` | 3 | Discount joins + ML training + Gold predictions | bronzerawdata | bronze, silver, gold |
| `silver-cleanse` | 1 | Silver cleansing only (filter + dedupe) | bronzerawdata | bronze, silver |
| `etl-step1` | 9 | Full ETL with schema validation | bronzerawdata | bronze, silver, gold |

#### BI & Model Notebooks

| Notebook | Cells | Purpose | Default Lakehouse |
|----------|-------|---------|-------------------|
| `create-sm` | 1 | Creates NYCTaxiTrips semantic model via sempy FabricRestClient | goldcurated |
| `push-to-pbi` | 1 | Pushes 50K gold rows to Power BI Push dataset (10K batches) | goldcurated |

#### Utility Notebooks

| Notebook | Cells | Purpose |
|----------|-------|---------|
| `test-min` | 1 | Spark connectivity test (`print(spark.version)`) |
| `test-read` | 1 | Bronze table read test (`SELECT COUNT(*)`) |
| `lakehouse-etl` | 5 | Initial ETL attempt (embedded lakehouse metadata) |
| `lakehouse-etl2` | 5 | Revised ETL with timestamp_ntz handling |

---

### Data Pipeline

**Pipeline: `Bronze2Silver`** (Exercise 2.7 from workshop)

| Setting | Value |
|---------|-------|
| Activity | ForEach (Sequential) |
| Variable | `table_name` = `["green201501", "green202301"]` |
| Inner Activity | Notebook (`notebook-2`) |
| Parameter | `table_name: @item()` |

The pipeline iterates over both table names and runs the transformation notebook for each, producing all 6 silver tables.

---

### Semantic Model

**Name:** `NYCTaxiTrips`

| Property | Value |
|----------|-------|
| Rows | 50,002 |
| Columns | 13 |
| Source Table | `goldcurated.greentaxi_predicted` |
| Mode | Push Dataset |
| Verified via DAX | RowCount: 50,002 \| Avg Duration: 13.4 min \| Avg Predicted: 18.9 min |

**DAX Measures (4):**

| Measure | Expression | Result |
|---------|-----------|--------|
| Avg Trip Duration | `AVERAGE(greentaxi_predicted[trip_duration])` | 13.4 min |
| Avg Predicted Duration | `AVERAGE(greentaxi_predicted[predictedtrip_duration])` | 18.9 min |
| Median Tip | `MEDIAN(greentaxi_predicted[tip_amount])` | — |
| Avg Fare | `AVERAGE(greentaxi_predicted[fare_amount])` | — |

---

### Power BI Report

**Name:** `NYC Taxi Trip Analysis`  
**Format:** PBIR (Power BI Report as code)  
**Pages:** 3 | **Visuals:** 14 | **Validated:** ✅ (0 errors, 20 files)

---

## Notebook Code — Complete Reference

### Notebook: Bronze to Silver Transform

**File:** `notebooks/bronze-to-silver/notebook-content.ipynb`  
**Cells:** 5 | **Lakehouse:** bronzerawdata (default), silvercleansed, goldcurated

#### Cell 1 — Data Cleansing

```python
# Read bronze tables, filter invalid records, remove duplicates, write to silver
df15 = spark.sql('SELECT * FROM bronzerawdata.green201501') \
    .filter('fare_amount > 0 AND trip_distance > 0 AND passenger_count > 0') \
    .dropDuplicates()
df15.write.mode('overwrite').format('delta') \
    .saveAsTable('silvercleansed.green201501_cleansed')

df23 = spark.sql('SELECT * FROM bronzerawdata.green202301') \
    .filter('fare_amount > 0 AND trip_distance > 0 AND passenger_count > 0') \
    .dropDuplicates()
df23.write.mode('overwrite').format('delta') \
    .saveAsTable('silvercleansed.green202301_cleansed')
```

**What it does:**
- Reads raw Delta tables from Bronze
- Filters out records with zero/negative fare, distance, or passengers
- Removes duplicate rows
- Writes cleansed data as managed Delta tables in Silver lakehouse

#### Cell 2 — Monthly Fare Aggregations

```python
from pyspark.sql.functions import *

for tag in ['201501', '202301']:
    df = spark.table(f'silvercleansed.green{tag}_cleansed')
    yr_mn = f'{tag[:4]}_{tag[4:]}'
    agg = df.withColumn('m', month('lpep_pickup_datetime')) \
        .withColumn('y', year('lpep_pickup_datetime')) \
        .groupBy('y','m') \
        .agg(
            round(avg('fare_amount'), 2).alias('avg_fare'),
            round(avg('trip_distance'), 2).alias('avg_dist'),
            round(avg('tip_amount'), 2).alias('avg_tip')
        )
    agg.write.mode('overwrite').format('delta') \
        .saveAsTable(f'silvercleansed.green{tag}_avg_fare_per_month_{yr_mn}')
```

**What it does:**
- Loops over both years (2015, 2023)
- Extracts month/year from pickup datetime
- Computes average fare, distance, and tip per month
- Writes aggregation tables to Silver

#### Cell 3 — Discount Joins

```python
try:
    dfd = spark.read.option('header','true').option('inferSchema','true') \
        .csv('Files/NYC-Taxi-Discounts-Per-Day.csv')
    dfd = dfd.withColumn('dt', to_date(col('date'), 'yyyy-MM-dd'))

    for tag in ['201501', '202301']:
        df = spark.table(f'silvercleansed.green{tag}_cleansed')
        j = df.withColumn('pdate', to_date(col('lpep_pickup_datetime').cast('timestamp')))
        j = j.join(dfd, j['pdate'] == dfd['dt'], 'left')
        j = j.withColumn('discount_amt',
            when(col('discount').isNotNull(), col('fare_amount') * col('discount') / 100)
            .otherwise(lit(0.0)))
        j = j.withColumn('final_fare', col('fare_amount') - col('discount_amt'))
        j.write.mode('overwrite').format('delta') \
            .saveAsTable(f'silvercleansed.green{tag}_discounts')
except Exception as e:
    print(f'Discount error (non-fatal): {e}')
```

**What it does:**
- Reads discount CSV from Bronze Files/
- Joins cleansed data with discounts on pickup date (left join)
- Calculates `discount_amt` and `final_fare`
- Non-fatal try/except so pipeline continues if CSV is missing

---

### Notebook: Silver to Gold ML Pipeline

**File:** `notebooks/silver-to-gold/notebook-content.ipynb`  
**Cells:** 3 | **Lakehouse:** bronzerawdata (default), silvercleansed, goldcurated

#### Cell 1 — ML Model Training (GBT Regressor)

```python
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml import Pipeline

# Feature engineering from 2015 data
df_ml = spark.table('silvercleansed.green201501_cleansed')
df_ml = df_ml \
    .withColumn('pu', col('lpep_pickup_datetime').cast('timestamp')) \
    .withColumn('do_ts', col('lpep_dropoff_datetime').cast('timestamp')) \
    .withColumn('trip_duration', (unix_timestamp('do_ts') - unix_timestamp('pu')) / 60.0) \
    .filter('trip_duration > 1 AND trip_duration < 120') \
    .withColumn('pickupHour', hour('pu')) \
    .withColumn('pickupDOW', dayofweek('pu')) \
    .withColumn('pax', col('passenger_count').cast('double'))

# ML Pipeline
assembler = VectorAssembler(
    inputCols=['trip_distance', 'fare_amount', 'pickupHour', 'pickupDOW', 'pax'],
    outputCol='features', handleInvalid='skip')
gbt = GBTRegressor(
    featuresCol='features', labelCol='trip_duration',
    predictionCol='predictedtrip_duration',
    maxIter=10, maxDepth=4)
model = Pipeline(stages=[assembler, gbt]).fit(df_ml.limit(15000))
```

**ML Model Details:**

| Parameter | Value |
|-----------|-------|
| Algorithm | Gradient Boosted Trees (GBTRegressor) |
| Training Data | 2015 cleansed (sampled 15,000 rows) |
| Features | trip_distance, fare_amount, pickupHour, pickupDOW, passenger_count |
| Target | trip_duration (minutes) |
| Max Iterations | 10 |
| Max Depth | 4 |
| Invalid Handling | skip |

#### Cell 2 — Apply Model to 2023 Data & Save Gold

```python
# Apply to 2023 data with enriched features
df23s = spark.table('silvercleansed.green202301_cleansed')
df23s = df23s \
    .withColumn('pu', col('lpep_pickup_datetime').cast('timestamp')) \
    .withColumn('do_ts', col('lpep_dropoff_datetime').cast('timestamp')) \
    .withColumn('trip_duration', (unix_timestamp('do_ts') - unix_timestamp('pu')) / 60.0) \
    .filter('trip_duration > 1 AND trip_duration < 120') \
    .withColumn('pickupHour', hour('pu')) \
    .withColumn('pickupDOW', dayofweek('pu')) \
    .withColumn('pickupDate', to_date('pu')) \
    .withColumn('weekDayName', date_format('pu', 'EEEE')) \
    .withColumn('timeBins',
        when(col('pickupHour').between(6, 11), 'Morning')
        .when(col('pickupHour').between(12, 17), 'Afternoon')
        .when(col('pickupHour').between(18, 22), 'Evening')
        .otherwise('Night')) \
    .withColumn('pax', col('passenger_count').cast('double'))

preds = model.transform(df23s)
gold = preds.select(
    'VendorID', 'lpep_pickup_datetime', 'lpep_dropoff_datetime',
    'passenger_count', 'trip_distance', 'fare_amount', 'tip_amount',
    'total_amount', 'trip_duration', 'predictedtrip_duration',
    'pickupHour', 'pickupDOW', 'pickupDate', 'weekDayName', 'timeBins')
gold.write.mode('overwrite').format('delta') \
    .saveAsTable('goldcurated.greentaxi_predicted')
```

**Feature Engineering:**

| Feature | Logic | Example |
|---------|-------|---------|
| trip_duration | `(dropoff - pickup) / 60` seconds→minutes | 15.2 min |
| pickupHour | `hour(pickup_timestamp)` | 8, 14, 22 |
| pickupDOW | `dayofweek(pickup_timestamp)` | 1=Sun, 7=Sat |
| pickupDate | `to_date(pickup_timestamp)` | 2023-01-15 |
| weekDayName | `date_format(ts, 'EEEE')` | Monday, Friday |
| timeBins | Hour ranges → categorical | Morning (6-11), Afternoon (12-17), Evening (18-22), Night |

---

## Power BI Report — Visual Details

### Page 1: Trip Analysis (4 visuals)

| Visual | Type | Position | Size | Data Binding |
|--------|------|----------|------|-------------|
| `date_slicer` | Slicer | (30, 30) | 250×50 | pickupDate |
| `duration_by_timebin` | Clustered Column Chart | (30, 100) | 580×280 | X: timeBins, Y: trip_duration + predictedtrip_duration |
| `duration_by_weekday` | Area Chart | (640, 100) | 600×280 | X: weekDayName, Y: trip_duration + predictedtrip_duration |
| `duration_trend` | Line Chart | (30, 400) | 1210×280 | X: pickupDate, Y: trip_duration + predictedtrip_duration |

### Page 2: Duration Predictions (3 visuals)

| Visual | Type | Position | Size | Data Binding |
|--------|------|----------|------|-------------|
| `actual_vs_predicted` | Scatter Chart | (30, 30) | 600×350 | X: trip_duration, Y: predictedtrip_duration |
| `pred_by_dow` | Clustered Bar Chart | (660, 30) | 580×350 | Category: weekDayName, Y: predictedtrip_duration + trip_duration |
| `detail_table` | Table | (30, 400) | 1210×280 | pickupDate, trip_distance, fare_amount, trip_duration, predictedtrip_duration |

### Page 3: KPI Summary (7 visuals)

| Visual | Type | Position | Size | Data Binding |
|--------|------|----------|------|-------------|
| `card_tip` | Card | (30, 30) | 280×120 | tip_amount |
| `card_fare` | Card | (340, 30) | 280×120 | fare_amount |
| `card_duration` | Card | (650, 30) | 280×120 | trip_duration |
| `card_predicted` | Card | (960, 30) | 280×120 | predictedtrip_duration |
| `trips_donut` | Donut Chart | (30, 180) | 400×350 | Category: timeBins, Value: total_amount |
| `fare_by_vendor` | Bar Chart | (460, 180) | 400×350 | Category: VendorID, Value: fare_amount |
| `dist_gauge` | Gauge | (890, 180) | 350×350 | Value: trip_distance |

---

## Semantic Model — Measures & Schema

**Model:** `NYCTaxiTrips`  
**Source:** `goldcurated.greentaxi_predicted`  
**Rows:** 50,002  
**Mode:** Push Dataset

### DAX Measures

```dax
Avg Trip Duration = AVERAGE(greentaxi_predicted[trip_duration])
-- Result: 13.4 minutes

Avg Predicted Duration = AVERAGE(greentaxi_predicted[predictedtrip_duration])
-- Result: 18.9 minutes

Median Tip = MEDIAN(greentaxi_predicted[tip_amount])

Avg Fare = AVERAGE(greentaxi_predicted[fare_amount])
```

### Validation Query

```dax
EVALUATE
ROW(
    "RowCount", COUNTROWS(greentaxi_predicted),
    "AvgDuration", AVERAGE(greentaxi_predicted[trip_duration]),
    "AvgPredicted", AVERAGE(greentaxi_predicted[predictedtrip_duration])
)
-- Returns: 50,002 | 13.4 | 18.9
```

---

## How to Deploy This Solution

### Prerequisites

- Microsoft Fabric capacity (Trial or F2+)
- `pip install ms-fabric-cli pbi-cli-tool`
- Authenticate: `fab auth login`

### Step-by-Step

1. **Create workspace** and 3 lakehouses (bronzerawdata, silvercleansed, goldcurated)
2. **Download** NYC Taxi parquet files + discount CSV (see [Data Sources](#data-sources))
3. **Upload** files to `bronzerawdata/Files/` and load as Delta tables
4. **Import** `notebooks/bronze-to-silver/` notebook → run it (produces Silver layer)
5. **Import** `notebooks/silver-to-gold/` notebook → run it (trains ML model, produces Gold layer)
6. **Import** `report/` folder → report binds to the semantic model automatically
7. **Open** the report in Power BI to view dashboards

---

## Key Learnings & Gotchas

| # | Learning | Detail |
|---|---------|--------|
| 1 | **Notebook format matters** | Fabric notebooks need `dependencies.lakehouse` in metadata with `known_lakehouses`, `default_lakehouse`, and `default_lakehouse_workspace_id` |
| 2 | **Cell source format** | Source must be a single string with `\n` — not separate list items without newlines |
| 3 | **timestamp_ntz** | Fabric uses `timestamp_ntz` type; must `.cast('timestamp')` before `unix_timestamp()` |
| 4 | **Schema differences** | 2015 vs 2023 NYC data has type diffs (passenger_count: long vs double) — handle with `.cast()` |
| 5 | **Delta table loading** | `fab table load` handles Parquet→Delta conversion with automatic V-Order optimization |
| 6 | **Push datasets** | Power BI Push API accepts 10K rows per batch; great for programmatic dataset population |
| 7 | **PBIR reports** | `pbi-cli-tool` creates code-based reports that can be version-controlled and imported to Fabric |
| 8 | **Capacity matters** | Trial capacity may have Spark startup issues; F16+ recommended for production |

---

## Project Structure

```
fabric-lakehouse-end-to-end/
├── README.md                           # This comprehensive guide
├── LICENSE                             # MIT License
├── .gitignore
├── data/
│   └── NYC-Taxi-Discounts-Per-Day.csv  # Discount reference data (365 rows)
├── notebooks/
│   ├── bronze-to-silver/               # Fabric .Notebook format
│   │   ├── .platform                   # Notebook metadata (type, displayName)
│   │   └── notebook-content.ipynb      # 5 cells: cleanse + aggregate + discount + ML + gold
│   └── silver-to-gold/                 # Fabric .Notebook format
│       ├── .platform
│       └── notebook-content.ipynb      # 3 cells: discount joins + ML training + gold predictions
├── report/
│   ├── NYC Taxi Trip Analysis.pbip     # PBIP project entry point
│   ├── NYC Taxi Trip Analysis.Report/  # PBIR report definition
│   │   ├── .platform                   # Report metadata
│   │   ├── definition.pbir             # Dataset binding configuration
│   │   └── definition/
│   │       ├── report.json             # Report-level settings
│   │       ├── version.json            # PBIR version
│   │       └── pages/
│   │           ├── pages.json          # Page registry
│   │           ├── trip_analysis/      # Page 1: 4 visuals (slicer, column, area, line)
│   │           ├── predictions/        # Page 2: 3 visuals (scatter, bar, table)
│   │           └── kpi_summary/        # Page 3: 7 visuals (4 cards, donut, bar, gauge)
│   └── NYC Taxi Trip Analysis.SemanticModel/
│       ├── .platform
│       ├── definition.pbism            # Semantic model entry point
│       └── definition/
│           └── model.tmdl              # TMDL model definition (tables, measures)
└── scripts/
    ├── create_nb.py                    # Python: generates bronze→silver notebook JSON
    ├── create_remaining.py             # Python: generates silver→gold notebook JSON
    └── create_push_nb.py              # Python: generates PBI push notebook JSON
```

---

## References

- [Microsoft Fabric Lakehouse Overview](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-overview)
- [Medallion Architecture in Fabric](https://learn.microsoft.com/en-us/fabric/onelake/onelake-medallion-lakehouse-architecture)
- [PySpark MLlib — GBTRegressor](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.regression.GBTRegressor.html)
- [Power BI PBIR Format](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-report)
- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Build Your First End-to-End Lakehouse Solution (Workshop)](https://github.com/AmishSinhaMS/Build-Your-First-End-to-End-Lakehouse-Solution)

---

## License

This project is licensed under the [MIT License](LICENSE).
