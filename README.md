# ETL Toll Data Pipeline with Apache Airflow

## Project Overview

This project implements an ETL (Extract, Transform, Load) pipeline using Apache Airflow to process toll data from multiple source files with different formats (CSV, TSV, and fixed-width).

**Author:** Amin Safout Ali  
**Email:** aminsafoutali@gmail.com  
**Course:** ETL and Data Pipelines with Shell, Airflow, and Kafka (Coursera)  
**Schedule:** Daily at midnight

---

## DAG Tasks Overview

The `ETL_toll_data.py` DAG consists of **6 sequential tasks**:

| Task | Description |
|------|-------------|
| `unzip_data` | Extracts `tolldata.tgz` archive to the raw data directory |
| `extract_data_from_csv` | Extracts columns 1-4 from `vehicle-data.csv` |
| `extract_data_from_tsv` | Extracts columns 5-7 from `tollplaza-data.tsv` |
| `extract_data_from_fixed_width` | Extracts columns 10-11 from `payment-data.txt` |
| `consolidate_data` | Merges all extracted data into a single CSV file |
| `transform_data` | Converts `vehicle_type` to uppercase |

---

## Data Flow

```
tolldata.tgz
    │
    ▼
┌─────────────────┐
│  unzip_data     │ ──► vehicle-data.csv
└─────────────────┘    tollplaza-data.tsv
    │                  payment-data.txt
    ▼
┌─────────────────────────┐
│  extract_data_from_csv  │ ──► staging/csv_data.csv
└─────────────────────────┘
    │
    ▼
┌─────────────────────────┐
│  extract_data_from_tsv  │ ──► staging/tsv_data.csv
└─────────────────────────┘
    │
    ▼
┌─────────────────────────────────┐
│  extract_data_from_fixed_width  │ ──► staging/fixed_width_data.csv
└─────────────────────────────────┘
    │
    ▼
┌─────────────────────┐
│  consolidate_data   │ ──► staging/extracted_data.csv
└─────────────────────┘
    │
    ▼
┌───────────────────┐
│  transform_data   │ ──► transformed/transformed_data.csv
└───────────────────┘
```

---

## Source Data Files

| File | Format | Location | Extracted Fields |
|------|--------|----------|------------------|
| `vehicle-data.csv` | CSV | `raw/` | Rowid, Timestamp, Anonymized Vehicle number, Vehicle type |
| `tollplaza-data.tsv` | TSV | `raw/` | Number of axles, Tollplaza id, Tollplaza code |
| `payment-data.txt` | Fixed-width | `raw/` | Type of Payment code, Vehicle Code |

---

## Directory Structure

```text
etl_airflow/
├── dags/
│   ├── ETL_toll_data.py          # Main DAG file
│   └── finalassignment/
│       ├── raw/                  # Source data files
│       │   ├── vehicle-data.csv
│       │   ├── tollplaza-data.tsv
│       │   ├── payment-data.txt
│       │   └── fileformats.txt
│       ├── staging/              # Intermediate files
│       │   ├── csv_data.csv
│       │   ├── tsv_data.csv
│       │   ├── fixed_width_data.csv
│       │   └── extracted_data.csv
│       └── transformed/          # Final output
│           └── transformed_data.csv
├── Dockerfile
├── docker-compose.override.yml
├── requirements.txt
├── packages.txt
├── airflow_settings.yaml
└── README.md
```

---

## Prerequisites

- **Docker Desktop** (Windows/macOS) or **Docker Engine** (Linux)
- **Astro CLI** - Install via:
  ```bash
  # Windows (PowerShell)
  winget install astronomer.astro
  
  # macOS
  brew install astro
  
  # Linux
  curl -sSL https://install.astronomer.io | sudo bash
  ```

---

## Setup & Running

### 1. Start Airflow
```bash
cd etl_airflow
astro dev start
```

This starts 5 Docker containers:
- **Postgres** - Metadata database
- **Scheduler** - Task monitoring & triggering
- **DAG Processor** - DAG parsing
- **API Server** - Airflow UI & API
- **Triggerer** - Deferred task handling

### 2. Access Airflow UI
- URL: http://localhost:8080/
- Username: `admin`
- Password: `admin`

### 3. Run the DAG
1. Find `ETL_toll_data` in the DAG list
2. Toggle the DAG on (if not auto-enabled)
3. Trigger the DAG manually or wait for scheduled run

### 4. Verify Output
Check the transformed output:
```bash
# Inside the scheduler container
docker exec -it etl_airflow-scheduler-1 cat /usr/local/airflow/dags/finalassignment/transformed/transformed_data.csv
```

### 5. Stop Airflow
```bash
astro dev stop
```

---

## Task Details

### 1. unzip_data
```bash
tar -xzf /usr/local/airflow/dags/finalassignment/tolldata.tgz -C /usr/local/airflow/dags/finalassignment/raw/
```
Extracts the compressed tarball containing source data files.

### 2. extract_data_from_csv
```bash
cut -d"," -f1,2,3,4 /usr/local/airflow/dags/finalassignment/raw/vehicle-data.csv > staging/csv_data.csv
```
Extracts: `Rowid`, `Timestamp`, `Anonymized Vehicle number`, `Vehicle type`

### 3. extract_data_from_tsv
```bash
cut -f5,6,7 /usr/local/airflow/dags/finalassignment/raw/tollplaza-data.tsv | tr '\t' ',' > staging/tsv_data.csv
```
Extracts: `Number of axles`, `Tollplaza id`, `Tollplaza code` (converts TSV to CSV)

### 4. extract_data_from_fixed_width
```bash
awk '{print $10 "," $11}' /usr/local/airflow/dags/finalassignment/raw/payment-data.txt > staging/fixed_width_data.csv
```
Extracts: `Type of Payment code`, `Vehicle Code` (positions 10-11)

### 5. consolidate_data
```bash
paste -d "," csv_data.csv tsv_data.csv fixed_width_data.csv > extracted_data.csv
```
Combines all three extracted files into one CSV with comma delimiter.

### 6. transform_data
```bash
tr "[a-z]" "[A-Z]" < extracted_data.csv > transformed_data.csv
```
Converts all lowercase letters to uppercase (standardizes `vehicle_type`).

---

## Default DAG Parameters

| Parameter | Value |
|-----------|-------|
| Owner | Amin Safout Ali |
| Start Date | April 20, 2026 |
| Schedule | Daily (`timedelta(days=1)`) |
| Retries | 1 |
| Retry Delay | 5 minutes |
| Email | aminsafoutali@gmail.com |

---

## Troubleshooting

**Ports already in use:**
```bash
# Check what's using port 8080
netstat -ano | findstr :8080

# Or change port in docker-compose.override.yml
```

**Container issues:**
```bash
# Rebuild containers
astro dev restart

# View logs
astro dev logs
```

---

## License

This project is part of the Coursera "ETL and Data Pipelines with Shell, Airflow, and Kafka" course final assignment.
