import 'dotenv/config';
import mongoose from 'mongoose';
import { SmartScoutModel } from '../models/smartscout.js';
import { S3Client, PutObjectCommand } from '@aws-sdk/client-s3';

function nowIso() {
  return new Date().toISOString();
}

/**
 * Determine CSV fields to include.
 * Reads from CSV_FIELDS env (comma-separated) or uses defaults.
 */
function getCsvFields() {
  const fromEnv = (process.env.CSV_FIELDS || '').trim();
  if (fromEnv) return fromEnv.split(',').map((s) => s.trim()).filter(Boolean);
  return [
    'name',
    'primaryCategory',
    'primarySubCategory',
    'businessName',
    'amazonSellerId',
    'state',
    'country',
    'zipCode',
    'companyDomainSource',
    'companyDomain'
  ];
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

async function main() {
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');
  await mongoose.connect(mongoUri);

  const fields = getCsvFields();
  const select = Object.fromEntries(fields.map((f) => [f, 1]));
  // Export only requested fields by default; include _id only if explicitly requested.
  select._id = fields.includes('_id') ? 1 : 0;

  const filter = { companyDomainSource: 'clearbit' };

  const prefix = process.env.S3_EXPORT_PREFIX || 'smartscout-exports';
  const baseName = process.env.S3_EXPORT_BASENAME || 'clearbit-domains';
  const batchSize = Number(process.env.EXPORT_BATCH_SIZE || 5000);

  let batch = 1;
  let total = 0;
  let buffer = [];

  console.log(`${nowIso()} | Starting export | filter=${JSON.stringify(filter)} | batchSize=${batchSize}`);

  const cursor = SmartScoutModel.find(filter)
    .select(select)
    .sort({ _id: 1 })
    .lean()
    .cursor();

  for await (const doc of cursor) {
    buffer.push(doc);
    if (buffer.length >= batchSize) {
      const csv = toCsv(buffer, fields);
      const key = `${prefix}/${baseName}-B${String(batch).padStart(3, '0')}.csv`;
      if (process.env.EXPORT_DRY_RUN === 'true') {
        console.log(`${nowIso()} | [dry-run] Would upload ${buffer.length} rows to s3://${process.env.S3_BUCKET}/${key}`);
      } else {
        await uploadCsvToS3(csv, key);
        console.log(`${nowIso()} | Uploaded ${buffer.length} rows to s3://${process.env.S3_BUCKET}/${key}`);
      }
      total += buffer.length;
      batch += 1;
      buffer = [];
    }
  }

  if (buffer.length) {
    const csv = toCsv(buffer, fields);
    const key = `${prefix}/${baseName}-B${String(batch).padStart(3, '0')}.csv`;
    if (process.env.EXPORT_DRY_RUN === 'true') {
      console.log(`${nowIso()} | [dry-run] Would upload ${buffer.length} rows to s3://${process.env.S3_BUCKET}/${key}`);
    } else {
      await uploadCsvToS3(csv, key);
      console.log(`${nowIso()} | Uploaded ${buffer.length} rows to s3://${process.env.S3_BUCKET}/${key}`);
    }
    total += buffer.length;
  }

  console.log(`${nowIso()} | Export complete | totalRows=${total}`);
  await mongoose.disconnect();
}

main().catch(async (err) => {
  console.error(`${nowIso()} | Fatal error:`, err);
  try {
    await mongoose.disconnect();
  } catch {
    // ignore
  }
  process.exit(1);
});
