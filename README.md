# STEDI Human Balance Analytics — Data Lakehouse on AWS

## Project Overview

This project builds a data lakehouse solution on AWS for the STEDI Step Trainer, a fitness device that detects steps and works in conjunction with a mobile app accelerometer. The goal is to curate the data from multiple sources and prepare it for a machine learning model that detects steps accurately.

---

## Architecture

The solution follows a three-zone lakehouse architecture:

```
Landing Zone → Trusted Zone → Curated Zone
(raw data)     (filtered)     (ML-ready)
```

### Data Flow

```
customer_landing (956)
        ↓ filter: shareWithResearchAsOfDate not null
customer_trusted (482)
        ↓ join: email = user
customers_curated (482)

accelerometer_landing (81,273)
        ↓ join: user = email (customer_trusted)
accelerometer_trusted (40,981)

step_trainer_landing (28,680)
        ↓ join: serialNumber = serialNumber (customers_curated)
step_trainer_trusted (14,460)
        ↓ join: sensorReadingTime = timeStamp
machine_learning_curated (43,681)
```

---

## Data Sources

| Source | Description | Fields |
|--------|-------------|--------|
| **Customer** | Site and compliance data | serialNumber, email, shareWithResearchAsOfDate, ... |
| **Accelerometer** | Mobile app motion data | timeStamp, user, x, y, z |
| **Step Trainer** | IoT sensor data | sensorReadingTime, serialNumber, distanceFromObject |

---

## AWS Services Used

| Service | Purpose |
|---------|---------|
| **AWS S3** | Storage for all data zones |
| **AWS Glue** | ETL jobs for data transformation |
| **AWS Glue Catalog** | Metadata catalog for all tables |
| **AWS Athena** | SQL queries to verify data |

---

## Repository Structure

```
stedi-lakehouse/
│
├── README.md
│
├── scripts/
│   ├── sql/
│   │   ├── customer_landing.sql          # DDL for customer landing table
│   │   ├── accelerometer_landing.sql     # DDL for accelerometer landing table
│   │   └── step_trainer_landing.sql      # DDL for step trainer landing table
│   │
│   └── glue/
│       ├── customer_trusted.py           # Filter customers who agreed to research
│       ├── accelerometer_trusted.py      # Filter accelerometer by trusted customers
│       ├── customers_curated.py          # Customers with accelerometer data
│       ├── step_trainer_trusted.py       # Step trainer for curated customers
│       └── machine_learning_curated.py   # Final aggregated ML table
│
└── screenshots/
    ├── customer_landing_count.png
    ├── customer_landing_data.png
    ├── accelerometer_landing_count.png
    ├── accelerometer_landing_data.png
    ├── step_trainer_landing_count.png
    ├── step_trainer_landing_data.png
    └── customer_trusted.png
```

---

## Row Counts per Zone

| Table | Zone | Row Count |
|-------|------|-----------|
| customer_landing | Landing | 956 |
| accelerometer_landing | Landing | 81,273 |
| step_trainer_landing | Landing | 28,680 |
| customer_trusted | Trusted | 482 |
| accelerometer_trusted | Trusted | 40,981 |
| step_trainer_trusted | Trusted | 14,460 |
| customers_curated | Curated | 482 |
| machine_learning_curated | Curated | 43,681 |

---

## How to Run

### 1. Upload raw data to S3
Upload the JSON files to the following S3 paths:
- `s3://stedi-lakehouse-victor/customer/landing/`
- `s3://stedi-lakehouse-victor/accelerometer/landing/`
- `s3://stedi-lakehouse-victor/step_trainer/landing/`

### 2. Create Landing Zone tables
Run the SQL scripts in `scripts/sql/` on AWS Athena to register the landing tables in the Glue Catalog.

### 3. Run Glue Jobs in order
Execute the Glue Jobs in the following order:
1. `customer_trusted`
2. `accelerometer_trusted`
3. `customers_curated`
4. `step_trainer_trusted`
5. `machine_learning_curated`

### 4. Verify row counts
After each job, query the resulting table in Athena and confirm the expected row count.
