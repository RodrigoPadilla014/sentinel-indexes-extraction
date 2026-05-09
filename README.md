# NDVI & Radar Extraction Pipeline — Sentinel-1 and Sentinel-2 for Sugarcane Monitoring

This pipeline extracts field-level vegetation and radar indices from Sentinel-1 and Sentinel-2 satellite imagery for ~104,000 sugarcane lot-seasons across Guatemala's Pacific coast, covering seven campaign years (2019–2026). It runs entirely on AWS Batch and supports three parallel pipelines: a Sentinel-2 NDVI pipeline (NDVI, NDWI-11, MSI-11), a Sentinel-2 VI pipeline (EVI2, LSWI, GNDVI, NDRE, NDVIre, CIre), and a Sentinel-1 radar pipeline (RVI, RATIO, NRB, RFDI, VH, VV). All indices are computed at the lot level and output as Parquet files to S3.

---

## Project Structure

```
ndvi-radar-extraction/
├── docker/          — Dockerfiles and container entrypoints
├── sentinel1/       — S1 radar pipeline (process, submit, audit, requirements)
├── sentinel2/       — S2 vegetation pipeline (process_vi, process_ndvi, submit, audit, requirements)
├── tools/           — Shared utilities (check_status.py)
├── logs/            — Job ID JSON files from each submission run
├── investigation/   — Ad-hoc diagnostic scripts for null analysis
└── terraform/       — AWS infrastructure (Batch, ECR, IAM, CloudWatch)
```

---

## Pipelines

### Sentinel-2 NDVI (`sentinel2/process_ndvi.py`)
- One AWS Batch job per shapefile per date
- Queries Sentinel-2 L2A imagery via STAC API (Element84)
- Computes NDVI, NDWI-11, MSI-11 from raw NIR/RED/SWIR16 bands
- Outputs Parquet to `s3://ndvi-extraction/output/sentinel2/ndvi/{campaign}/`

### Sentinel-2 VI (`sentinel2/process_vi.py`)
- One AWS Batch job per shapefile per date (runs in parallel with NDVI)
- Same STAC source, additional bands (Green, RedEdge1, B8A)
- Computes EVI2, LSWI, GNDVI, NDRE, NDVIre, CIre with mean/max/min/std per lot
- Outputs Parquet to `s3://ndvi-extraction/output/sentinel2/vi/{campaign}/`

### Sentinel-1 Radar (`sentinel1/process_s1.py`)
- One AWS Batch job per 100-lot chunk per campaign year
- Queries Sentinel-1 GRD via Google Earth Engine for all acquisitions in the year
- Computes RVI, RATIO, NRB, RFDI, VH, VV in linear and dB scale
- Outputs Parquet to `s3://ndvi-extraction/output/sentinel1/{campaign}/`

---

## Indices

| Index | Formula | Pipeline |
|---|---|---|
| NDVI | (NIR − Red) / (NIR + Red) | S2 NDVI |
| NDWI-11 | (NIR − SWIR16) / (NIR + SWIR16) | S2 NDVI |
| MSI-11 | SWIR16 / NIR | S2 NDVI |
| EVI2 | 2.5 × (NIR − Red) / (NIR + 2.4×Red + 1) | S2 VI |
| LSWI | (NIR − SWIR16) / (NIR + SWIR16) | S2 VI |
| GNDVI | (NIR − Green) / (NIR + Green) | S2 VI |
| NDRE | (NIR − RedEdge1) / (NIR + RedEdge1) | S2 VI |
| NDVIre | (B8A − RedEdge1) / (B8A + RedEdge1) | S2 VI |
| CIre | (B8A / RedEdge1) − 1 | S2 VI |
| RVI | 4·σ°VH / (σ°VV + σ°VH) | S1 Radar |
| RATIO | σ°VV / σ°VH | S1 Radar |
| NRB | (σ°VH − σ°VV) / (σ°VH + σ°VV) | S1 Radar |
| RFDI | (σ°VV − σ°VH) / (σ°VV + σ°VH) | S1 Radar |
| VH / VV | σ°VH / σ°VV (dB) | S1 Radar |

Each index is stored as `_promedio`, `_max`, `_min`, `_std` per lot per acquisition date.

---

## S3 Structure

```
s3://ndvi-extraction/
├── shapefiles/
│   └── BUFFER/
│       └── {year}/          — one shapefile per campaign year (e.g. 2019-2020.shp)
├── keys/
│   └── gee_key.json         — GEE service account key (not in repo)
└── output/
    ├── sentinel2/
    │   ├── ndvi/
    │   │   └── {campaign}/  — {YYYYMMDD}_indices_ndvi.parquet
    │   └── vi/
    │       └── {campaign}/  — {YYYYMMDD}_indices_vi.parquet
    ├── sentinel1/
    │   └── {campaign}/      — chunk_{offset:06d}_s1_indices.parquet
    └── audit/               — coverage CSVs from audit jobs
```

Campaign years follow the sugarcane harvest calendar: `2019-2020` spans November 1, 2019 → November 1, 2020.

---

## Infrastructure

Managed with Terraform (`terraform/`):

| Resource | Details |
|---|---|
| ECR | Two repositories: `ndvi-extraction-radar`, `ndvi-extraction-vegetation` |
| AWS Batch | EC2 r6i.large (2 vCPU / 16 GB), scales 0 → 96 vCPUs |
| Job definitions | `ndvi-extraction-radar` (3 retries), `ndvi-extraction-vegetation` (3 retries) |
| IAM | Roles for Batch service, EC2 instances, ECS task execution |
| CloudWatch | Log group `/aws/batch/ndvi-extraction` (7-day retention) |
| SNS | Email alerts when jobs fail after all retries |

The S3 bucket is not managed by Terraform — referenced by name only.

---

## Setup

```bash
git clone <repo>
cd ndvi-radar-extraction

# Deploy infrastructure
cd terraform
terraform init
terraform apply -var="alert_email=your@email.com"
cd ..

# Authenticate Docker with ECR
aws ecr get-login-password --region us-east-1 | \
  docker login --username AWS --password-stdin <ecr-url>

# Build and push both images (from project root)
docker build -f docker/Dockerfile_radar -t <ecr-radar-url>:latest .
docker push <ecr-radar-url>:latest

docker build -f docker/Dockerfile_vegetation -t <ecr-vegetation-url>:latest .
docker push <ecr-vegetation-url>:latest
```

A GEE service account key must be uploaded to `s3://ndvi-extraction/keys/gee_key.json` before running S1 jobs.

---

## Submitting Jobs

```bash
# Full pipeline — all years, all dates
python sentinel1/submit_s1.py
python sentinel2/submit_s2.py

# One year only
python sentinel1/submit_s1.py --year 2025
python sentinel2/submit_s2.py --year 2025

# Specific date range (S1 only)
python sentinel1/submit_s1.py --year 2025 --start-date 2025-01-01 --end-date 2025-03-31

# Specific dates from file (S2 only)
python sentinel2/submit_s2.py --dates-file my_dates.txt

# Test — first N chunks/dates only
python sentinel1/submit_s1.py --year 2025 --jobs 2
python sentinel2/submit_s2.py --year 2025 --jobs 3

# Preview without submitting
python sentinel1/submit_s1.py --dry-run
python sentinel2/submit_s2.py --dry-run
```

---

## Monitoring & Retries

```bash
# Check status of any submission
python tools/check_status.py logs/job_ids_s1_*.json logs/job_ids_s2_*.json

# List failed jobs
python tools/check_status.py logs/job_ids_s1_*.json --failed

# Automatically resubmit all failed jobs
python tools/check_status.py logs/job_ids_s1_*.json --resubmit-failed
```

Logs are available in CloudWatch:
`AWS Console → CloudWatch → Log groups → /aws/batch/ndvi-extraction`

---

## Coverage Audit

After all jobs complete, submit audit jobs to verify output completeness:

```bash
# S1 audit — checks GEE available dates vs parquet coverage per lot
aws batch submit-job --job-name "s1-audit" \
  --job-queue ndvi-extraction-queue \
  --job-definition ndvi-extraction-radar \
  --container-overrides '{"environment":[{"name":"SCRIPT_TYPE","value":"audit"},{"name":"S3_BUCKET","value":"ndvi-extraction"}]}'

# S2 audit — checks STAC available dates vs parquet existence and validity
aws batch submit-job --job-name "s2-audit" \
  --job-queue ndvi-extraction-queue \
  --job-definition ndvi-extraction-vegetation \
  --container-overrides '{"environment":[{"name":"SCRIPT_TYPE","value":"audit"},{"name":"S3_BUCKET","value":"ndvi-extraction"}]}'
```

Audit reports are saved to `s3://ndvi-extraction/output/audit/`.

| Column | Description |
|---|---|
| `parquet_exists` | Whether an output file was produced |
| `pct_valid` | Fraction of lots with non-null index values |
| `missing_dates` | (S1) Dates available in GEE but absent from parquet |
| `null_dates` | (S1) Dates present but all-null — swath edge, expected |
