# SmartScout Pipeline (Sellers + Brands → Deduped → Domains → Export)

This repo contains multiple one-off ETL scripts. This document is the **SmartScout** runbook: which file to run, in what order, and what each step writes.

## Collections produced

- `smartscout-v2` (sellers imported from SmartScout API)
- `smartscout-brand` (brands imported from SmartScout API)
- `smartScout_deduped` (master table keyed by `amazonSellerId` / `_id`)

## Environment variables

Common:

- `MONGODB_URI` (main warehouse DB)

SmartScout API import:

- `SMARTSCOUT_API_TOKEN`
- `SMARTSCOUT_MARKETPLACE` (default `US`)

Domains (GPT):

- `OPENAI_API_KEY`

Domains (Storeleads/Clearbit script):

- `MONGODB_URI_STORELEAD` (Storeleads DB)

Export to S3:

- `S3_BUCKET`
- `AWS_REGION` (default `us-east-1`)
- AWS credentials in env/instance role (e.g. `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`)

## Step-by-step (recommended order)

### 1) Import sellers from SmartScout → `smartscout-v2`

File: `src/api/run_smart_scout.js`

Purpose:
- Calls SmartScout `/api/sellers/search` and inserts seller rows into Mongo.

Run:

- `node src/api/run_smart_scout.js`

Useful tuning env vars:
- `SMARTSCOUT_API_BASE` (override API URL)
- `SMARTSCOUT_PAGE_SIZE` (default 1000)
- `SMARTSCOUT_LOG_EVERY_PAGES`

### 2) Import brands from SmartScout → `smartscout-brand` (and optional JSONL)

File: `src/api/run_smart_scout_brands.js`

Purpose:
- Calls SmartScout `/api/brands/search` and stores results in `smartscout-brand`.
- Also writes a local JSONL file by default (useful for debugging/auditing).

Run:

- `node src/api/run_smart_scout_brands.js`

Useful tuning env vars:
- `SMARTSCOUT_BRANDS_PAGE_SIZE` / `SMARTSCOUT_PAGE_SIZE`
- `SMARTSCOUT_REQUESTS_PER_SEC`
- `SMARTSCOUT_BRANDS_MIN_MONTHLY_REVENUE` (default 10000)
- `SMARTSCOUT_BRANDS_MIN_AVG_PRICE` (default 30)
- `SMARTSCOUT_BRANDS_OUT` (default `smartscout_brands.jsonl`)
- `SMARTSCOUT_BRANDS_APPEND=true` (append to JSONL)

### 3) Build the master table (dedupe) → `smartScout_deduped`

File: `src/api/run_smartscout_dedupe.js`

Purpose:
- Merges:
  - sellers from `smartscout-v2`
  - brands from `smartscout-brand`
- Writes one document per `amazonSellerId` into `smartScout_deduped`.
- Sets `kind` to indicate whether the record has seller data, brand data, or both.
- Stores brands as an array (deduped by brand id).

Run:

- `node src/api/run_smartscout_dedupe.js`

Useful tuning env vars:
- `SMARTSCOUT_DEDUPE_BULK_BATCH`
- `SMARTSCOUT_DEDUPE_LOG_EVERY`

### 4) (Optional) Backfill missing sellers in `smartScout_deduped` from legacy v1 → `smartscout`

File: `src/api/run_backfills.js`

Purpose:
- Finds deduped docs with `amazonSellerId` present but missing `seller`.
- Looks up the seller in legacy collection `smartscout` (v1) and updates `smartScout_deduped`.

Run:

- `node src/api/run_backfills.js`

Useful tuning env vars:
- `SMARTSCOUT_BACKFILL_LOOKUP_BATCH`
- `SMARTSCOUT_BACKFILL_BULK_BATCH`
- `SMARTSCOUT_BACKFILL_EXPECTED_MISSING`
- `SMARTSCOUT_BACKFILL_SAMPLE_ID`

### 5) Company domain enrichment (choose one)

#### 5A) GPT domain enrichment (current main approach)

File: `src/api/run_deduped_company_domains_gpt.js`

Purpose:
- Uses OpenAI (`gpt-4.1-mini`) to infer the **root domain**.
- Updates `companyDomain` only when it is still missing.
- Writes AI metadata fields (`companyDomainAi*`) and logs token usage + estimated spend.

Important:
- Current eligibility filter includes `companyDomainClearbit` being present (non-empty). This is intentional per current script logic.
- The script prints an **initial eligible count** and the query each loop.

Run:

- `node src/api/run_deduped_company_domains_gpt.js`

Useful tuning env vars:
- `DEDUPED_DOMAIN_GPT_BATCH_SIZE` (default 250)
- `DEDUPED_DOMAIN_GPT_CONCURRENCY` (default 25)
- `DEDUPED_DOMAIN_GPT_LOG_EVERY`
- `DEDUPED_DOMAIN_GPT_FORCE_RETRY=true`

#### 5B) Storeleads → Clearbit enrichment (older approach)

File: `src/api/run_deduped_company_domains.js`

Purpose:
- Tries Storeleads first (by company name), then Clearbit autocomplete.
- Writes `companyDomain`, `companyDomainSource`, `companyDomainQuery`, `companyDomainFetchedAt`.

Run:

- `node src/api/run_deduped_company_domains.js`

### 6) Export deduped records with `companyDomain` → CSV to S3 (5k chunks)

File: `src/api/run_export_deduped_company_domains.js`

Purpose:
- Exports only docs where `companyDomain` exists and is non-empty.
- Excludes brand data (seller fields are flattened).
- Uploads CSV batches to S3.

Dry-run (no S3 upload):
- `EXPORT_DRY_RUN=true node src/api/run_export_deduped_company_domains.js`

Real run:
- `node src/api/run_export_deduped_company_domains.js`

Useful tuning env vars:
- `EXPORT_CHUNK_SIZE` (default 5000)
- `EXPORT_LOG_EVERY`
- `S3_EXPORT_PREFIX` (default `exports`)
- `S3_EXPORT_BASENAME` (default `smartscout-deduped-domains`)
