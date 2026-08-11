# STEDI Human Balance Analytics

**A production-style AWS Glue + Spark lakehouse pipeline that turns raw IoT sensor streams into a privacy-compliant, ML-ready training set — built to solve a real data quality incident, not a toy dataset.**

[![AWS Glue](https://img.shields.io/badge/AWS-Glue-8C4FFF?logo=amazonaws&logoColor=white)](https://aws.amazon.com/glue/)
[![Amazon S3](https://img.shields.io/badge/Amazon-S3-569A31?logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)
[![Amazon Athena](https://img.shields.io/badge/Amazon-Athena-FF9900?logo=amazonaws&logoColor=white)](https://aws.amazon.com/athena/)
[![Apache Spark](https://img.shields.io/badge/Apache-Spark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-lightgrey)](#)

![Human Balance Analytics demo](https://raw.githubusercontent.com/Sunday-Okey/data-engineering-aws/refs/heads/main/Projects/STEDI%20Human%20Balance%20Analytics/gif.gif)

---

## TL;DR

STEDI sells a step-trainer balance device with a companion mobile app. Their data science team needed a clean, privacy-compliant dataset to train a step-detection ML model — but the fulfillment system had a serial-number collision bug that made it impossible to trust device data at face value, and only a subset of customers had actually consented to research use.

I designed and built a **five-stage AWS Glue/Spark lakehouse** (Landing → Trusted → Curated) that:

- Enforces **consent-based access control** at the row level, in the pipeline itself — not as an afterthought
- **Detects and works around a real fulfillment data quality bug** (duplicate serial numbers across 30 device batches) by re-deriving trustworthy device-to-customer mappings from corroborating accelerometer data
- Applies **automated data quality gates** (`AWS Glue Data Quality` / DQDL) on every write
- Produces a final join of **34,437 labeled sensor readings** ready for ML training, traceable back to **956 raw customer records** and **~110K raw sensor events**, with every stage validated in Amazon Athena

| Metric | Value |
|---|---|
| Raw sensor events ingested (accelerometer + step trainer) | 109,953 |
| Raw customer records ingested | 956 |
| Customers who share data for research | 482 (50.4%) |
| Customers with verified accelerometer activity **and** consent | 464 |
| Trusted accelerometer readings (consent-filtered) | 32,025 |
| Trusted step-trainer readings (matched to verified customers) | 14,460 |
| **Final ML training rows produced** | **34,437** |
| AWS Glue ETL jobs | 5 |
| Data sources unified | 3 (customer, accelerometer, step trainer) |

---

## The Problem

STEDI's data science team needed one thing: a trustworthy table of step-trainer sensor readings, correctly labeled to a customer, from customers who had actually agreed to have their data used for research. Two things stood in the way:

1. **A privacy requirement, not a suggestion.** Only customers who explicitly opted in (`shareWithResearchAsOfDate`) may have their sensor data touch the training set — and only readings recorded *after* their consent timestamp count.
2. **A fulfillment defect.** A bug in the STEDI website reused the same ~30 device serial numbers across millions of customer records. Step Trainer IoT data carries the *correct* serial number, but joining it directly to the (corrupted) customer table would silently mismatch a device to the wrong person.

The fix: since accelerometer records are keyed by verified customer email (not the broken serial number), I used accelerometer activity as a trust anchor — a customer only "counts" as curated if they have both consent **and** corroborating accelerometer activity — and only then joined Step Trainer readings against that trusted, de-duplicated customer set.

---

## Architecture

Medallion-style lakehouse: three zones, five Glue jobs, each write gated by an automated data quality check and registered in the Glue Catalog for Athena.

```mermaid
flowchart LR
    subgraph Landing["🟤 Landing Zone (raw, semi-structured)"]
        CL[("customer_landing<br/>956 records")]
        AL[("accelerometer_landing<br/>81,273 records")]
        SL[("step_trainer_landing<br/>28,680 records")]
    end

    subgraph Trusted["🟡 Trusted Zone (consent-filtered, validated)"]
        CT[("customer_trusted<br/>482 records")]
        AT[("accelerometer_trusted<br/>32,025 records")]
        ST[("step_trainer_trusted<br/>14,460 records")]
    end

    subgraph Curated["🟢 Curated Zone (ML-ready)"]
        CC[("customer_curated<br/>464 records")]
        MLC[("machine_learning_curated<br/>34,437 records")]
    end

    CL -- "Job 1: filter to research consent" --> CT
    CT -- "Job 2: join on email + consent-date filter" --> AT
    AL --> AT
    CT -- "Job 3: keep customers w/ accelerometer activity" --> CC
    AL --> CC
    CC -- "Job 4: fix serial-number bug via verified device list" --> ST
    SL --> ST
    AT -- "Job 5: join on matching timestamp" --> MLC
    ST --> MLC
```

**Verification loop:** every Glue Table is queryable in Amazon Athena immediately after each job runs, so row counts and consent-filtering logic are checked before the next stage builds on top of it (see [Query Verification](#query-verification-athena) below).

---

## Pipeline Stages

### Stage 0 — Landing: Schema-on-read with Glue + Athena
Three `CREATE EXTERNAL TABLE` definitions ([`customer_landing.sql`](customer_landing.sql), [`accelerometer_landing.sql`](accelerometer_landing.sql), [`step_trainer_landing.sql`](step_trainer_landing.sql)) register the raw JSON dropped in S3 as queryable Glue/Athena tables — no data movement, just a schema contract over `s3://.../landing/`.

### Stage 1 — Customer Trusted ([`customer_landing_to_trusted.py`](customer_landing_to_trusted.py))
Glue job filters `customer_landing` down to rows where `shareWithResearchAsOfDate IS NOT NULL`, runs it through an `EvaluateDataQuality` ruleset, and writes to `customer_trusted` with the Glue Catalog auto-updated (`enableUpdateCatalog=True`).

### Stage 2 — Accelerometer Trusted ([`accelerometer_landing_to_trusted.py`](accelerometer_landing_to_trusted.py))
Joins `accelerometer_landing` to `customer_trusted` on `email = user`, **and** filters out any reading recorded before the customer's consent date:
```sql
select a.user, a.timestamp, a.x, a.y, a.z
from customerTrusted c
join accelerometerLanding a on c.email = a.user
and c.sharewithresearchasofdate <= a.timestamp
```

### Stage 3 — Customer Curated ([`customer_trusted_to_curated.py`](customer_trusted_to_curated.py))
Same join, inverted — keeps only customers who *also* have accelerometer activity, proving they're an active, verifiable device user rather than a dormant registration. This curated list becomes the trust anchor for solving the serial-number bug.

### Stage 4 — Step Trainer Trusted ([`step_trainer_landing_to_trusted.py`](step_trainer_landing_to_trusted.py))
Joins `step_trainer_landing` to `customer_curated` on `serialnumber` — since `customer_curated` only contains customers already verified via accelerometer activity, this sidesteps the duplicate-serial-number defect instead of trusting the corrupted raw mapping.

### Stage 5 — Machine Learning Curated ([`machine_learning_curated.py`](machine_learning_curated.py))
Final join of `accelerometer_trusted` and `step_trainer_trusted` on matching timestamp, producing one unified, labeled, consent-compliant table ready to hand to the data science team for model training.

---

## Query Verification (Athena)

Every stage was validated with Athena queries against the live Glue Catalog rather than assumed correct — screenshots of each are included in this repo (`*_landing.png`, `*_trusted.png`, `*_curated.png`, `machine_learning_curated.png`) as an audit trail:

| Table | Rows returned |
|---|---|
| `customer_landing` | 956 |
| `customer_trusted` | 482 |
| `customer_curated` | 464 |
| `accelerometer_landing` | 81,273 |
| `accelerometer_trusted` | 32,025 |
| `step_trainer_landing` | 28,680 |
| `step_trainer_trusted` | 14,460 |
| `machine_learning_curated` | 34,437 |

---

## Tech Stack

| Layer | Tools |
|---|---|
| Storage | Amazon S3 (landing / trusted / curated zones) |
| Processing | Apache Spark on AWS Glue (PySpark, Glue Dynamic Frames) |
| Cataloging | AWS Glue Data Catalog |
| Data quality | AWS Glue Data Quality (DQDL rulesets on every sink) |
| Query / validation | Amazon Athena |
| Orchestration authoring | AWS Glue Studio (visual job DAGs) + Jupyter (`Spark and Human Balance.ipynb`) |
| Language | Python 3 |

---

## Repository Structure

```
STEDI Human Balance Analytics/
├── README.md
├── Spark and Human Balance.ipynb          # exploratory/dev notebook
│
├── customer_landing.sql                   # Glue table DDL — raw customer JSON
├── accelerometer_landing.sql              # Glue table DDL — raw accelerometer JSON
├── step_trainer_landing.sql               # Glue table DDL — raw step trainer JSON
│
├── customer_landing_to_trusted.py         # Job 1: consent filter
├── accelerometer_landing_to_trusted.py    # Job 2: consent-verified accel readings
├── customer_trusted_to_curated.py         # Job 3: verified-active customer list
├── step_trainer_landing_to_trusted.py     # Job 4: serial-number bug workaround
├── machine_learning_curated.py            # Job 5: final ML training join
│
├── project data/                          # sample raw JSON (landing zone inputs)
│   ├── customer/landing/
│   ├── accelerometer/landing/
│   └── step_trainer/landing/
│
└── *.png / gif.gif                        # Athena query-result screenshots (verification evidence)
```

---

## Why This Project Matters

This isn't a "load a CSV, run a query" exercise. It models the two things that separate a data engineer from a data engineer who's shipped something real:

- **Privacy has to be enforced in the pipeline, not bolted on.** Consent filtering happens at the row level, at every stage, using the actual timestamp comparison the business rule demands — not a one-time filter that goes stale.
- **Real data is dirty, and you have to reason your way around it.** The serial-number collision couldn't be fixed by cleaning the source data (it wasn't available) — it required re-architecting the join path to route through a table that was independently trustworthy.

## Running This Project

1. Upload the contents of `project data/` to your own S3 bucket, mirroring the `landing/` structure.
2. Update the `LOCATION` in each `.sql` file and the S3 paths in each `.py` job to point at your bucket.
3. Run the three `CREATE EXTERNAL TABLE` statements in Athena to register the landing zone.
4. Deploy `customer_landing_to_trusted.py` and `accelerometer_landing_to_trusted.py` as AWS Glue jobs and run them.
5. Deploy `customer_trusted_to_curated.py`, then `step_trainer_landing_to_trusted.py`, then `machine_learning_curated.py`, in that order (each depends on the prior job's output table).
6. Validate row counts and consent filtering in Athena at each stage.

---

## About

Built as part of the Udacity Data Engineering with AWS Nanodegree, extended with real data quality problem-solving beyond the base rubric.

**Author:** Sunday Okechukwu · [sunnybest4500@gmail.com](mailto:sunnybest4500@gmail.com)
