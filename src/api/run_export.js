import 'dotenv/config';
import mongoose from 'mongoose';
import { RecordModel } from '../models/record.js';
import { S3Client, PutObjectCommand } from '@aws-sdk/client-s3';

/**
 * Mapping of human-readable sales bands to numeric ranges.
 * Values are inclusive and expressed in cents.
 */
const BAND_RANGES = {
  '$3k-$10k': { min: 300000, max: 1000000 },
  '$10k-$50k': { min: 1000000, max: 5000000 },
  '$51k-$100k': { min: 5100000, max: 10000000 },
  '$101k-$250k': { min: 10100000, max: 25000000 },
  '$251k-$5M': { min: 25100000, max: 500000000 }
};

/**
 * Convert cents-level range to a band code for S3 filenames.
 * Example: {min: 5_100_000, max: 10_000_000} => "051_100"
 * Logic: code numbers are thousands of dollars: `cents / 100_000`.
 * Pad values < 1000 to three digits, leave >= 1000 as-is.
 */
function toBandCode({ min, max }) {
  const toThousands = (cents) => Math.round(cents / 100000);
  const fmt = (k) => (k < 1000 ? String(k).padStart(3, '0') : String(k));
  return `${fmt(toThousands(min))}_${fmt(toThousands(max))}`;
}

/**
 * Parse and validate the band argument from CLI.
 * Returns the band label string if valid, otherwise throws.
 */
function parseArgs() {
  const band = process.argv[2];
  if (!band) throw new Error('Usage: node src/api/run_export.js "<band>"');
  if (!BAND_RANGES[band]) {
    const opts = Object.keys(BAND_RANGES).join(', ');
    throw new Error(`Invalid band: ${band}. Allowed: ${opts}`);
  }
  return band;
}

/**
 * Determine CSV fields to include.
 * Reads from CSV_FIELDS env (comma-separated) or uses defaults.
 */
function getCsvFields() {
  const fromEnv = (process.env.CSV_FIELDS || '').trim();
  if (fromEnv) return fromEnv.split(',').map((s) => s.trim()).filter(Boolean);
  // Default to only the requested fields
  return ['name', 'tld1', 'region', 'country_code', '_id', 'estimated_sales'];
}

/**
 * Escape a single CSV cell value according to RFC 4180 rules.
 */
function escapeCsv(val) {
  if (val === null || val === undefined) return '';
  const s = String(val);
  const needsQuote = s.includes(',') || s.includes('\n') || s.includes('"');
  const escaped = s.replaceAll('"', '""');
  return needsQuote ? `"${escaped}"` : escaped;
}

/**
 * Convert an array of plain objects (docs) to CSV text.
 * The first row is a header using provided field names.
 */
function toCsv(rows, fields) {
  const header = fields.join(',');
  const lines = rows.map((doc) => fields.map((f) => escapeCsv(doc[f])).join(','));
  return `${header}\n${lines.join('\n')}`;
}

/**
 * Upload a CSV string to S3 at the provided key.
 * Requires AWS credentials and S3_BUCKET/AWS_REGION in env.
 */
async function uploadCsvToS3(csvText, key) {
  const region = process.env.AWS_REGION || 'us-east-1';
  const bucket = process.env.S3_BUCKET;
  if (!bucket) throw new Error('Missing env S3_BUCKET');
  const client = new S3Client({ region });
  const cmd = new PutObjectCommand({
    Bucket: bucket,
    Key: key,
    Body: Buffer.from(csvText, 'utf8'),
    ContentType: 'text/csv',
    ACL: 'public-read'
  });
  await client.send(cmd);
}

/**
 * Orchestrate the export:
 * - Validate band and compute filter
 * - Connect to MongoDB
 * - Paginate `RecordModel` in 5k chunks by `_id`
 * - Generate CSV and upload each batch to S3
 */
async function main() {
  const band = parseArgs();
  const { min, max } = BAND_RANGES[band];
  const bandCode = toBandCode({ min, max });

  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');
  await mongoose.connect(mongoUri);

  const fields = getCsvFields();
  const select = Object.fromEntries(fields.map((f) => [f, 1]));
  // Always include `_id` if not specified
  if (!select._id) select._id = 1;

  const filter = { estimated_sales: { $gte: min, $lte: max } };
  let batch = 1;
  let total = 0;
  let buffer = [];

  console.log(`Starting export for band ${band} -> ${JSON.stringify(filter)} | code ${bandCode}`);

  const cursor = RecordModel.find(filter)
    .select(select)
    .lean()
    .cursor();

  for await (const doc of cursor) {
    buffer.push(doc);
    if (buffer.length >= 5000) {
      const csv = toCsv(buffer, fields);
      const key = `${process.env.S3_EXPORT_PREFIX || 'exports'}/${bandCode}-B${String(batch).padStart(3, '0')}.csv`;
      if (process.env.EXPORT_DRY_RUN === 'true') {
        console.log(`[dry-run] Would upload ${buffer.length} rows to s3://${process.env.S3_BUCKET}/${key}`);
      } else {
        await uploadCsvToS3(csv, key);
        console.log(`Uploaded ${buffer.length} rows to s3://${process.env.S3_BUCKET}/${key}`);
      }
      total += buffer.length;
      batch += 1;
      buffer = [];
    }
  }

  if (buffer.length) {
    const csv = toCsv(buffer, fields);
    const key = `${process.env.S3_EXPORT_PREFIX || 'exports'}/${bandCode}-B${String(batch).padStart(3, '0')}.csv`;
    if (process.env.EXPORT_DRY_RUN === 'true') {
      console.log(`[dry-run] Would upload ${buffer.length} rows to s3://${process.env.S3_BUCKET}/${key}`);
    } else {
      await uploadCsvToS3(csv, key);
      console.log(`Uploaded ${buffer.length} rows to s3://${process.env.S3_BUCKET}/${key}`);
    }
    total += buffer.length;
  }

  console.log(`Export complete. Total rows: ${total}`);
  await mongoose.disconnect();
}

main().catch(async (err) => {
  console.error(err);
  try { await mongoose.disconnect(); } catch { }
  process.exit(1);
});
