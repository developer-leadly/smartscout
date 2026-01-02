import 'dotenv/config';
import mongoose from 'mongoose';
import { S3Client, PutObjectCommand } from '@aws-sdk/client-s3';

import { SmartScoutDedupedModel } from '../models/smartscout_deduped.js';

const CHUNK_SIZE = Number(process.env.EXPORT_CHUNK_SIZE || 5000);
const LOG_EVERY = Number(process.env.EXPORT_LOG_EVERY || 25000);

const EXPORT_PREFIX = process.env.S3_EXPORT_PREFIX || 'exports';
const BASE_NAME = process.env.S3_EXPORT_BASENAME || 'smartscout-deduped-domains';
const DRY_RUN = process.env.EXPORT_DRY_RUN === 'true';

function nowIso() {
  return new Date().toISOString();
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

function getOutKey(batchNum) {
  const suffix = `B${String(batchNum).padStart(4, '0')}`;
  return `${EXPORT_PREFIX}/${BASE_NAME}-${suffix}.csv`;
}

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

const FIELDS = [
  // Identity & domain
  'amazonSellerId',
  'kind',
  'companyDomain',
  'companyDomainSource',
  'companyDomainQuery',
  'companyDomainFetchedAt',
  // Seller (flattened)
  'seller_name',
  'seller_businessName',
  'seller_street',
  'seller_city',
  'seller_state',
  'seller_country',
  'seller_zipCode',
  'seller_primaryCategoryId',
  'seller_primarySubCategory',
  'seller_estimateSales',
  'seller_avgPrice',
  'seller_percentFba',
  'seller_numberWinningBrands',
  'seller_numberAsins',
  'seller_numberTopAsins',
  'seller_numberReviewsLifetime',
  'seller_numberReviews30Days',
  'seller_moMGrowth',
  'seller_threeMonthGrowth',
  'seller_sixMonthGrowth',
  'seller_yearGrowth',
  'seller_moMGrowthCount',
  'seller_sixMonthGrowthCount',
  'seller_isSuspended',
  'seller_lastSuspendedDate',
  'seller_startedSellingDate',
  'seller_note',
  // Metadata
  'createdAt',
  'updatedAt'
];

function flattenDoc(doc) {
  const seller = doc?.seller || {};

  const amazonSellerId = doc?.amazonSellerId ?? doc?._id ?? null;

  return {
    amazonSellerId,
    kind: doc?.kind ?? null,
    companyDomain: doc?.companyDomain ?? null,
    companyDomainSource: doc?.companyDomainSource ?? null,
    companyDomainQuery: doc?.companyDomainQuery ?? null,
    companyDomainFetchedAt: doc?.companyDomainFetchedAt ?? null,

    seller_name: seller?.name ?? null,
    seller_businessName: seller?.businessName ?? null,
    seller_street: seller?.street ?? null,
    seller_city: seller?.city ?? null,
    seller_state: seller?.state ?? null,
    seller_country: seller?.country ?? null,
    seller_zipCode: seller?.zipCode ?? null,

    seller_primaryCategoryId: seller?.primaryCategoryId ?? null,
    seller_primarySubCategory: seller?.primarySubCategory ?? null,
    seller_estimateSales: seller?.estimateSales ?? null,
    seller_avgPrice: seller?.avgPrice ?? null,
    seller_percentFba: seller?.percentFba ?? null,

    seller_numberWinningBrands: seller?.numberWinningBrands ?? null,
    seller_numberAsins: seller?.numberAsins ?? null,
    seller_numberTopAsins: seller?.numberTopAsins ?? null,

    seller_numberReviewsLifetime: seller?.numberReviewsLifetime ?? null,
    seller_numberReviews30Days: seller?.numberReviews30Days ?? null,

    seller_moMGrowth: seller?.moMGrowth ?? null,
    seller_threeMonthGrowth: seller?.threeMonthGrowth ?? null,
    seller_sixMonthGrowth: seller?.sixMonthGrowth ?? null,
    seller_yearGrowth: seller?.yearGrowth ?? null,

    seller_moMGrowthCount: seller?.moMGrowthCount ?? null,
    seller_sixMonthGrowthCount: seller?.sixMonthGrowthCount ?? null,

    seller_isSuspended: seller?.isSuspended ?? null,
    seller_lastSuspendedDate: seller?.lastSuspendedDate ?? null,
    seller_startedSellingDate: seller?.startedSellingDate ?? null,

    seller_note: seller?.note ?? null,

    createdAt: doc?.createdAt ?? null,
    updatedAt: doc?.updatedAt ?? null
  };
}

async function main() {
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');

  await mongoose.connect(mongoUri);

  const filter = {
    seller: { $exists: true },
    companyDomain: { $exists: true, $nin: [null, ''] }
  };

  const projection = {
    _id: 1,
    amazonSellerId: 1,
    kind: 1,
    companyDomain: 1,
    companyDomainSource: 1,
    companyDomainQuery: 1,
    companyDomainFetchedAt: 1,
    seller: 1,
    createdAt: 1,
    updatedAt: 1
  };

  console.log(`${nowIso()} | Export starting | chunkSize=${CHUNK_SIZE} | s3Prefix=${EXPORT_PREFIX} baseName=${BASE_NAME}`);

  const cursor = SmartScoutDedupedModel.find(filter).select(projection).sort({ _id: 1 }).lean().cursor();

  let batchNum = 1;
  let processed = 0;
  let buffer = [];

  for await (const doc of cursor) {
    processed++;
    buffer.push(flattenDoc(doc));

    if (buffer.length >= CHUNK_SIZE) {
      const csv = toCsv(buffer, FIELDS);
      const key = getOutKey(batchNum);

      if (DRY_RUN) {
        console.log(`${nowIso()} | [dry-run] Would upload rows=${buffer.length} to s3://${process.env.S3_BUCKET}/${key}`);
      } else {
        await uploadCsvToS3(csv, key);
        console.log(`${nowIso()} | Uploaded rows=${buffer.length} to s3://${process.env.S3_BUCKET}/${key}`);
      }

      batchNum++;
      buffer = [];
    }

    if (processed % LOG_EVERY === 0) {
      console.log(`${nowIso()} | Progress processed=${processed} batches=${batchNum - 1}`);
    }
  }

  if (buffer.length) {
    const csv = toCsv(buffer, FIELDS);
    const key = getOutKey(batchNum);

    if (DRY_RUN) {
      console.log(`${nowIso()} | [dry-run] Would upload rows=${buffer.length} to s3://${process.env.S3_BUCKET}/${key}`);
    } else {
      await uploadCsvToS3(csv, key);
      console.log(`${nowIso()} | Uploaded rows=${buffer.length} to s3://${process.env.S3_BUCKET}/${key}`);
    }
  }

  console.log(`${nowIso()} | Export complete | processed=${processed} files=${batchNum}`);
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
