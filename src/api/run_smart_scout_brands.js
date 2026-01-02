import 'dotenv/config';
import mongoose from 'mongoose';
import fs from 'node:fs';
import path from 'node:path';

import { SmartScoutBrandModel } from '../models/smartscout_brand.js';

const API_URL =
  process.env.SMARTSCOUT_BRANDS_API_URL ||
  'https://smartscoutapi-east.azurewebsites.net/api/brands/search';

const API_TOKEN = process.env.SMARTSCOUT_API_TOKEN;
const MARKETPLACE = process.env.SMARTSCOUT_MARKETPLACE || 'US';

const PAGE_SIZE = Number(process.env.SMARTSCOUT_BRANDS_PAGE_SIZE || process.env.SMARTSCOUT_PAGE_SIZE || 1000);
const REQUESTS_PER_SEC = Number(process.env.SMARTSCOUT_REQUESTS_PER_SEC || 1);
const MIN_INTERVAL_MS = Math.ceil(1000 / Math.max(1, REQUESTS_PER_SEC));

const LOG_EVERY_PAGES = Number(process.env.SMARTSCOUT_LOG_EVERY_PAGES || 10);

const BATCH_SIZE = Number(process.env.BATCH_SIZE || 1000);

const MIN_MONTHLY_REVENUE = Number(process.env.SMARTSCOUT_BRANDS_MIN_MONTHLY_REVENUE || 10000);
const MIN_AVG_PRICE = Number(process.env.SMARTSCOUT_BRANDS_MIN_AVG_PRICE || 30);

const OUT_FILE = process.env.SMARTSCOUT_BRANDS_OUT || 'smartscout_brands.jsonl';
const APPEND = process.env.SMARTSCOUT_BRANDS_APPEND === 'true';

let lastCallAt = 0;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function nowIso() {
  return new Date().toISOString();
}

function buildRequestBody({ startRow, endRow }) {
  return {
    loadDefaultData: false,
    requiresFilter: false,
    filter: {
      monthlyRevenue: {
        min: MIN_MONTHLY_REVENUE
      },
      avgPrice: {
        min: MIN_AVG_PRICE
      },
      searchTexts: []
    },
    pageFilter: {
      startRow,
      endRow,
      includeTotalRowCount: true,
      sortModel: [],
      fields: [
        'note',
        'name',
        'brandScore',
        'primaryCategoryId',
        'primarySubcategory.subcategoryContextName',
        'monthlyRevenue',
        'ttm',
        'avgPrice',
        'avgVolume',
        'avgFbaSellers',
        'avgSellers',
        'dominantSeller.name',
        'dominantSeller.country',
        'dominantSellerBrandCoverage',
        'monthlyUnitsSold',
        'amazonIsr',
        'reviewRating',
        'totalReviews',
        'momGrowth',
        'momGrowth12',
        'totalProducts',
        'hasStorefront',
        'avgInStockRate90Day',
        'avgBuyBoxSuppression45Day',
        'totalEstFbaFees30Day',
        'id',
        'dominantSeller.amazonSellerId'
      ]
    }
  };
}

async function throttle() {
  const now = Date.now();
  const elapsed = now - lastCallAt;
  if (elapsed < MIN_INTERVAL_MS) {
    await sleep(MIN_INTERVAL_MS - elapsed);
  }
}

async function callSmartScoutBrands({ startRow, endRow }) {
  await throttle();

  const maxRetries = 4;
  let attempt = 0;
  let lastErr;

  while (attempt < maxRetries) {
    try {
      const res = await fetch(API_URL, {
        method: 'POST',
        headers: {
          Accept: 'application/json',
          'Content-Type': 'application/json-patch+json',
          Authorization: `Bearer ${API_TOKEN}`,
          'X-SmartScout-Marketplace': MARKETPLACE
        },
        body: JSON.stringify(buildRequestBody({ startRow, endRow }))
      });

      lastCallAt = Date.now();

      if (!res.ok) {
        const body = await res.text();
        throw new Error(`SmartScout API ${res.status} ${res.statusText}: ${body}`);
      }

      const text = await res.text();
      try {
        return JSON.parse(text);
      } catch {
        throw new Error(`Unexpected non-JSON response: ${text.slice(0, 250)}`);
      }
    } catch (err) {
      lastErr = err;
      attempt++;
      if (attempt >= maxRetries) break;

      const backoffMs = 1000 * attempt; // simple backoff while respecting req/sec
      console.warn(`${nowIso()} | API error (attempt ${attempt}/${maxRetries}) | sleeping ${backoffMs}ms | ${err?.message || err}`);
      await sleep(backoffMs);
    }
  }

  throw lastErr;
}

function extractRows(payload) {
  return payload?.payload || [];
}

function extractTotal(payload) {
  const candidates = [payload?.pageInfo?.totalRowCount];
  for (const v of candidates) {
    if (typeof v === 'number' && Number.isFinite(v)) return v;
  }
  return null;
}

function ensureOutDir(filePath) {
  const dir = path.dirname(filePath);
  if (!dir || dir === '.') return;
  fs.mkdirSync(dir, { recursive: true });
}

async function bulkInsert(rows) {
  const now = new Date();
  const docs = [];
  let skipped = 0;
  let inserted = 0;

  for (const row of rows) {
    if (!row || typeof row !== 'object') {
      skipped++;
      continue;
    }
    docs.push({ ...row, source: 'smartscout', ingestedAt: now, updatedAt: now, createdAt: now });
  }

  for (let i = 0; i < docs.length; i += BATCH_SIZE) {
    const chunk = docs.slice(i, i + BATCH_SIZE);
    try {
      await SmartScoutBrandModel.collection.insertMany(chunk, { ordered: false });
      inserted += chunk.length;
    } catch (err) {
      const nInserted =
        typeof err?.result?.nInserted === 'number'
          ? err.result.nInserted
          : Array.isArray(err?.insertedDocs)
            ? err.insertedDocs.length
            : 0;
      inserted += nInserted;
      console.warn(`${nowIso()} | bulkInsert partial failure | inserted=${nInserted}/${chunk.length} | ${err?.message || err}`);
    }
  }

  if (skipped) {
    console.warn(`${nowIso()} | bulkInsert skipped rows=${skipped} (non-object rows)`);
  }

  return { inserted, skipped };
}

async function main() {
  if (!API_TOKEN) throw new Error('Missing env SMARTSCOUT_API_TOKEN');
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');

  await mongoose.connect(mongoUri);

  ensureOutDir(OUT_FILE);
  const stream = fs.createWriteStream(OUT_FILE, { flags: APPEND ? 'a' : 'w' });

  const start = Date.now();
  let startRow = Number(process.env.SMARTSCOUT_BRANDS_START_ROW || process.env.SMARTSCOUT_START_ROW || 0);
  let total = null;
  let page = 0;
  let processed = 0;

  console.log(
    `${nowIso()} | SmartScout brands export starting | out=${OUT_FILE} | pageSize=${PAGE_SIZE} | rate=${REQUESTS_PER_SEC} req/sec | minMonthlyRevenue=${MIN_MONTHLY_REVENUE} | minAvgPrice=${MIN_AVG_PRICE}`
  );

  while (true) {
    const endRow = startRow + PAGE_SIZE;
    page++;

    console.log(`${nowIso()} | Fetch page=${page} | startRow=${startRow} endRow=${endRow}`);
    const payload = await callSmartScoutBrands({ startRow, endRow });

    if (total === null) {
      total = extractTotal(payload);
      if (total !== null) {
        console.log(`${nowIso()} | Total rows reported by API: ${total}`);
      } else {
        console.log(`${nowIso()} | Total rows not found in response; will continue until an empty page is returned`);
      }
    }

    const rows = extractRows(payload);
    console.log(`${nowIso()} | Received rows=${rows.length} | page=${page}`);

    if (!rows.length) {
      console.log(`${nowIso()} | No rows returned; stopping pagination.`);
      break;
    }

    const ingestedAt = nowIso();
    for (const row of rows) {
      if (!row || typeof row !== 'object') continue;
      stream.write(`${JSON.stringify({ ...row, source: 'smartscout', ingestedAt })}\n`);
    }

    const { inserted } = await bulkInsert(rows);
    if (inserted !== rows.length) {
      console.warn(`${nowIso()} | Insert mismatch | inserted=${inserted} received=${rows.length}`);
    }

    processed += rows.length;
    startRow += rows.length;

    const elapsedSec = (Date.now() - start) / 1000;
    const docsPerSec = (processed / Math.max(elapsedSec, 1)).toFixed(2);

    if (page % LOG_EVERY_PAGES === 0 || (total !== null && processed >= total)) {
      const pct = total ? ((processed / total) * 100).toFixed(2) : 'n/a';
      console.log(`${nowIso()} | Progress processed=${processed}${total ? `/${total}` : ''} (${pct}%) | avg=${docsPerSec} rows/sec`);
    }

    if (total !== null && processed >= total) {
      console.log(`${nowIso()} | Reached total rows; stopping.`);
      break;
    }
  }

  await new Promise((resolve, reject) => {
    stream.end((err) => (err ? reject(err) : resolve()));
  });

  const elapsedSec = (Date.now() - start) / 1000;
  const rowsPerSec = (processed / Math.max(elapsedSec, 1)).toFixed(2);
  console.log(`${nowIso()} | Completed SmartScout brands export | processed=${processed} | avg=${rowsPerSec} rows/sec`);

  await mongoose.disconnect();
}

main().catch((err) => {
  console.error(`${nowIso()} | Fatal error:`, err);
  try {
    mongoose.disconnect();
  } catch {
    // ignore
  }
  process.exit(1);
});
