import 'dotenv/config';
import mongoose from 'mongoose';
import { SmartScoutV2Model } from '../models/smartscout.js';

const API_URL = process.env.SMARTSCOUT_API_BASE || 'https://smartscoutapi-east.azurewebsites.net/api/sellers/search';
const API_TOKEN = process.env.SMARTSCOUT_API_TOKEN;
const MARKETPLACE = process.env.SMARTSCOUT_MARKETPLACE || 'US';

const PAGE_SIZE = Number(process.env.SMARTSCOUT_PAGE_SIZE || 1000);
const REQUESTS_PER_SEC = 1;
const MIN_INTERVAL_MS = Math.ceil(1000 / REQUESTS_PER_SEC);

const BATCH_SIZE = Number(process.env.BATCH_SIZE || 1000);
const LOG_EVERY_PAGES = Number(process.env.SMARTSCOUT_LOG_EVERY_PAGES || 10);

let lastCallAt = 0;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function nowIso() {
  return new Date().toISOString();
}

const CATEGORIES = [
  { id: 21, name: 'Appliances', nodeId: 2619525011 },
  { id: 2, name: 'Arts, Crafts & Sewing', nodeId: 2617941011 },
  { id: 13, name: 'Automotive', nodeId: 15684181 },
  { id: 6, name: 'Baby Products', nodeId: 165796011 },
  { id: 4, name: 'Beauty & Personal Care', nodeId: 3760911 },
  { id: 31, name: 'Books', nodeId: 283155 },
  { id: 62, name: 'Camera & Photo', nodeId: 502394 },
  { id: 27, name: 'CDs & Vinyl', nodeId: 5174 },
  { id: 19, name: 'Cell Phones & Accessories', nodeId: 2335752011 },
  { id: 9, name: 'Clothing, Shoes & Jewelry', nodeId: 7141123011 },
  { id: 20, name: 'Collectibles & Fine Art', nodeId: 4991425011 },
  { id: 15, name: 'Electronics', nodeId: 172282 },
  { id: 26, name: 'Entertainment', nodeId: 5088769011 },
  { id: 25, name: 'Gift Cards', nodeId: 2238192011 },
  { id: 10, name: 'Grocery & Gourmet Food', nodeId: 16310101 },
  { id: 17, name: 'Health & Household', nodeId: 3760901 },
  { id: 3, name: 'Home & Kitchen', nodeId: 1055398 },
  { id: 11, name: 'Industrial & Scientific', nodeId: 16310091 },
  { id: 37, name: 'Kitchen & Dining', nodeId: 284507 },
  { id: 38, name: 'Movies & TV', nodeId: 2625373011 },
  { id: 14, name: 'Musical Instruments', nodeId: 11091801 },
  { id: 18, name: 'Office Products', nodeId: 1064954 },
  { id: 8, name: 'Patio, Lawn & Garden', nodeId: 2972638011 },
  { id: 12, name: 'Pet Supplies', nodeId: 2619533011 },
  { id: 30, name: 'Software', nodeId: 229534 },
  { id: 5, name: 'Sports & Outdoors', nodeId: 3375251 },
  { id: 32, name: 'Team Sports', nodeId: 706809011 },
  { id: 7, name: 'Tools & Home Improvement', nodeId: 228013 },
  { id: 1, name: 'Toys & Games', nodeId: 165793011 },
  { id: 23, name: 'Video Games', nodeId: 468642 }
];

const categoryIdToName = new Map(CATEGORIES.map((c) => [c.id, c.name]));

function backfillPrimaryCategory(row) {
  const hasValue = row.primaryCategory !== null && row.primaryCategory !== undefined && String(row.primaryCategory).trim() !== '';
  if (hasValue) return row;
  const id = row.primaryCategoryId;
  if (id === null || id === undefined) return row;
  const name = categoryIdToName.get(id);
  if (!name) return row;
  return { ...row, primaryCategory: name };
}

function buildRequestBody({ startRow, endRow }) {
  return {
    loadDefaultData: false,
    requiresFilter: false,
    filter: {
      avgPrice: {
        min: 30,
        max: null
      },
      estimateSales: {
        min: 10000,
        max: null
      }
    },
    pageFilter: {
      startRow,
      endRow,
      includeTotalRowCount: true,
      sortModel: [],
      fields: [
        "name",
        "amazonSellerId",
        "primaryCategoryId",
        "primarySubCategory",
        "estimateSales",
        "avgPrice",
        "percentFba",
        "numberWinningBrands",
        "numberAsins",
        "numberTopAsins",
        "street",
        "city",
        "state",
        "country",
        "zipCode",
        "businessName",
        "numBrands1000",
        "numberReviewsLifetime",
        "numberReviews30Days",
        "moMGrowth",
        "threeMonthGrowth",
        "sixMonthGrowth",
        "yearGrowth",
        "moMGrowthCount",
        "sixMonthGrowthCount",
        "isSuspended",
        "lastSuspendedDate",
        "startedSellingDate",
        "amazonSellerId",
        "note"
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

async function callSmartScout({ startRow, endRow }) {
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

      const backoffMs = 1000 * attempt; // keep it simple and still respect 1/sec
      console.warn(`${nowIso()} | API error (attempt ${attempt}/${maxRetries}) | sleeping ${backoffMs}ms | ${err?.message || err}`);
      await sleep(backoffMs);
    }
  }

  throw lastErr;
}

function extractRows(payload) {

  return payload.payload || [];
}

function extractTotal(payload) {
  const candidates = [
    payload?.pageInfo?.totalRowCount
  ];
  for (const v of candidates) {
    if (typeof v === 'number' && Number.isFinite(v)) return v;
  }
  return null;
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
    const enriched = backfillPrimaryCategory(row);
    // Add a few useful metadata fields for traceability.
    docs.push({ ...enriched, source: 'smartscout', ingestedAt: now, updatedAt: now, createdAt: now });
  }

  for (let i = 0; i < docs.length; i += BATCH_SIZE) {
    const chunk = docs.slice(i, i + BATCH_SIZE);
    try {
      // Use the native driver for speed; unordered so a single bad doc won't stop the batch.
      await SmartScoutV2Model.collection.insertMany(chunk, { ordered: false });
      inserted += chunk.length;
    } catch (err) {
      // Unordered insertMany can still throw; count what we can and continue.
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

  const start = Date.now();
  let startRow = Number(process.env.SMARTSCOUT_START_ROW || 0);
  let total = null;
  let page = 0;
  let processed = 0;

  console.log(`${nowIso()} | SmartScout import starting | pageSize=${PAGE_SIZE} | rate=1 req/sec`);

  while (true) {
    const endRow = startRow + PAGE_SIZE;
    page++;

    console.log(`${nowIso()} | Fetch page=${page} | startRow=${startRow} endRow=${endRow}`);
    const payload = await callSmartScout({ startRow, endRow });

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
      console.log(`${nowIso()} | Progress processed=${processed}${total ? `/${total}` : ''} (${pct}%) | avg=${docsPerSec} docs/sec`);
    }

    if (total !== null && processed >= total) {
      console.log(`${nowIso()} | Reached total rows; stopping.`);
      break;
    }
  }

  const elapsedSec = (Date.now() - start) / 1000;
  const docsPerSec = (processed / Math.max(elapsedSec, 1)).toFixed(2);
  console.log(`${nowIso()} | Completed SmartScout import | processed=${processed} | avg=${docsPerSec} docs/sec`);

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
