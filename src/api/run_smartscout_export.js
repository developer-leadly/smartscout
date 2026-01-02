import 'dotenv/config';
import mongoose from 'mongoose';
import { SmartScoutModel } from '../models/smartscout.js';
import { S3Client, PutObjectCommand } from '@aws-sdk/client-s3';

const BATCH_ROWS = Number(process.env.SMARTSCOUT_EXPORT_BATCH_ROWS || 5000);
const KEY_PREFIX = (process.env.SMARTSCOUT_EXPORT_PREFIX || 'smartscout').replace(/^\/+|\/+$/g, '');

function nowIso() {
  return new Date().toISOString();
}

function getCsvFields() {
  const fromEnv = (process.env.CSV_FIELDS || '').trim();
  if (fromEnv) return fromEnv.split(',').map((s) => s.trim()).filter(Boolean);

  // Safe, useful defaults (can be overridden via CSV_FIELDS).
  return ['name', 'amazonSellerId', 'companyDomain', 'primaryCategory', 'primarySubCategory', 'country', 'state', 'estimateSales', 'businessName'];
}

function escapeCsv(val) {
  if (val === null || val === undefined) return '';
  const s = String(val);
  const needsQuote = s.includes(',') || s.includes('\n') || s.includes('"');
  const escaped = s.replaceAll('"', '""');
  return needsQuote ? `"${escaped}"` : escaped;
}

function toCsv(rows, fields) {
  const header = fields.join(',');
  const lines = rows.map((doc) => fields.map((f) => escapeCsv(doc[f])).join(','));
  return `${header}\n${lines.join('\n')}`;
}

async function uploadCsvToS3(csvText, key) {
  const region = process.env.AWS_REGION || 'us-east-2';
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

function buildKey(batchNumber) {
  const file = `B${String(batchNumber).padStart(3, '0')}.csv`;
  return `${KEY_PREFIX}/${file}`;
}

async function main() {
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');
  await mongoose.connect(mongoUri);

  const fields = getCsvFields();
  const select = Object.fromEntries(fields.map((f) => [f, 1]));
  if (!select._id) select._id = 1;

  const filter = { companyDomain: { $exists: true, $ne: null } };

  console.log(
    `${nowIso()} | SmartScout export starting | filter=${JSON.stringify(filter)} | batchRows=${BATCH_ROWS} | keyPrefix=${KEY_PREFIX}`
  );

  let batch = 1;
  let total = 0;
  let buffer = [];

  const cursor = SmartScoutModel.find(filter)
    .select(select)
    .lean()
    .cursor();

  for await (const doc of cursor) {
    buffer.push(doc);

    if (buffer.length >= BATCH_ROWS) {
      const csv = toCsv(buffer, fields);
      const key = buildKey(batch);

      if (process.env.EXPORT_DRY_RUN === 'true') {
        console.log(`${nowIso()} | [dry-run] Would upload rows=${buffer.length} key=${key}`);
      } else {
        await uploadCsvToS3(csv, key);
        console.log(`${nowIso()} | Uploaded rows=${buffer.length} key=${key}`);
      }

      total += buffer.length;
      batch += 1;
      buffer = [];
    }
  }

  if (buffer.length) {
    const csv = toCsv(buffer, fields);
    const key = buildKey(batch);

    if (process.env.EXPORT_DRY_RUN === 'true') {
      console.log(`${nowIso()} | [dry-run] Would upload rows=${buffer.length} key=${key}`);
    } else {
      await uploadCsvToS3(csv, key);
      console.log(`${nowIso()} | Uploaded rows=${buffer.length} key=${key}`);
    }

    total += buffer.length;
  }

  console.log(`${nowIso()} | SmartScout export complete | totalRows=${total} | files=${batch - (buffer.length ? 0 : 1)}`);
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
