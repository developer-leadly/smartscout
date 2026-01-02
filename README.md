# Leadlypro Warehouse ETL (One-Time Import)

This project imports a one-time StoreLeads gzip NDJSON file from S3 into MongoDB (Atlas or self-hosted), keeping S3 as the raw layer and MongoDB as the processed layer.

## Data Assumptions
- File: `s3://store-leads-lp/automation-full-data-__TS__.json.gz`
- Format: NDJSON (one JSON object per line), gzip-compressed.

## Environment
Copy `.env.example` to `.env` and fill values:

```
MONGODB_URI=...
AWS_REGION=us-east-1
S3_BUCKET=store-leads-lp
S3_PREFIX=automation-full-data-__TS__.json.gz
CONCURRENCY=8
```

## Install & Run (local)

```
npm install
npm run dev
```

Requires AWS credentials in your environment (e.g., `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and optional `AWS_SESSION_TOKEN`). The job streams from S3, gunzips, parses each line, normalizes, dedupes, and upserts into MongoDB.

## Deploy Options
- AWS Glue: Package as container or use Glue 4.0 with Node via shell wrapper; ideal for large batch jobs.
- AWS Batch/ECS Fargate: Build a container with this script and run a one-off task; cheapest at this scale.

### Container (local test)

```
docker build -t leadlypro-warehouse-etl .
docker run --rm --env-file .env leadlypro-warehouse-etl
```

### Docker Compose (local)

```
docker compose up --build
```

### Fargate (one-off task)
- Push the image to ECR and create a task definition with environment variables from your `.env`.
- Run a one-time task in the same region and VPC as your MongoDB egress settings allow.

## Schemas
- Company: Unique on `domain`, indexes on `name`, `platform`, `countryCode+region`.
- Contact: Unique on `email`, index on `domain`.

## Notes
- The ETL expects NDJSON; if your file is a single large JSON array, pre-convert to NDJSON.
- Tune `CONCURRENCY` based on MongoDB cluster size.

## SmartScout scripts

For the SmartScout sellers/brands → deduped → domain enrichment → export run order, see [README_SMARTSCOUT.md](README_SMARTSCOUT.md).
