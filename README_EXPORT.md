# Export by Sales Band

Exports up to 5k records per CSV for a chosen sales band and uploads each batch to S3.

- Bands: `$3k-$10k`, `$10k-$50k`, `$51k-$100k`, `$101k-$250k`, `$251k-$5M`
- Naming: `003_010-B001.csv`, `051_100-B002.csv`, `101_250-B001.csv`, `251_5000-B003.csv`

Environment variables:

```
MONGODB_URI=...
AWS_REGION=us-east-1
S3_BUCKET=your-bucket
S3_EXPORT_PREFIX=exports
# Optional: comma separated list of fields to include
CSV_FIELDS=_id,name,platform_domain,platform,country_code,region,estimated_sales
# Optional: to skip S3 upload and log
EXPORT_DRY_RUN=true
```

Run:

```
npm install
npm run export -- "$101k-$250k"
```

Notes:
- The filter translates bands to `{ estimated_sales: { $gte, $lte } }`.
- Pagination uses `_id` ascending and 5k limit per batch.
- Files are streamed to S3; set `EXPORT_DRY_RUN=true` to preview without upload.
