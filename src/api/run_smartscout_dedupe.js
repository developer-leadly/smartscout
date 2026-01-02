import 'dotenv/config';
import mongoose from 'mongoose';

import { SmartScoutV1Model, SmartScoutV2Model } from '../models/smartscout.js';
import { SmartScoutBrandModel } from '../models/smartscout_brand.js';
import { SmartScoutDedupedModel } from '../models/smartscout_deduped.js';

const BULK_BATCH = Number(process.env.SMARTSCOUT_DEDUPE_BULK_BATCH || 1000);
const LOG_EVERY = Number(process.env.SMARTSCOUT_DEDUPE_LOG_EVERY || 5000);

const BACKFILL_MISSING_SELLERS = process.env.SMARTSCOUT_BACKFILL_MISSING_SELLERS === 'true';
const LOOKUP_BATCH = Number(process.env.SMARTSCOUT_BACKFILL_LOOKUP_BATCH || 500);

function nowIso() {
  return new Date().toISOString();
}

function pickSellerFields(doc) {
  return {
    name: doc?.name ?? null,
    amazonSellerId: doc?.amazonSellerId ?? null,
    primaryCategoryId: doc?.primaryCategoryId ?? null,
    primarySubCategory: doc?.primarySubCategory ?? null,
    estimateSales: doc?.estimateSales ?? null,
    avgPrice: doc?.avgPrice ?? null,
    percentFba: doc?.percentFba ?? null,
    numberWinningBrands: doc?.numberWinningBrands ?? null,
    numberAsins: doc?.numberAsins ?? null,
    numberTopAsins: doc?.numberTopAsins ?? null,
    street: doc?.street ?? null,
    city: doc?.city ?? null,
    state: doc?.state ?? null,
    country: doc?.country ?? null,
    zipCode: doc?.zipCode ?? null,
    businessName: doc?.businessName ?? null,
    numBrands1000: doc?.numBrands1000 ?? null,
    numberReviewsLifetime: doc?.numberReviewsLifetime ?? null,
    numberReviews30Days: doc?.numberReviews30Days ?? null,
    moMGrowth: doc?.moMGrowth ?? null,
    threeMonthGrowth: doc?.threeMonthGrowth ?? null,
    sixMonthGrowth: doc?.sixMonthGrowth ?? null,
    yearGrowth: doc?.yearGrowth ?? null,
    moMGrowthCount: doc?.moMGrowthCount ?? null,
    sixMonthGrowthCount: doc?.sixMonthGrowthCount ?? null,
    isSuspended: doc?.isSuspended ?? null,
    lastSuspendedDate: doc?.lastSuspendedDate ?? null,
    startedSellingDate: doc?.startedSellingDate ?? null,
    note: doc?.note ?? null
  };
}

function pickBrandFields(doc) {
  return {
    note: doc?.note ?? null,
    name: doc?.name ?? null,
    brandScore: doc?.brandScore ?? null,
    primaryCategoryId: doc?.primaryCategoryId ?? null,
    primarySubcategoryContextName: doc?.primarySubcategory?.subcategoryContextName ?? null,
    monthlyRevenue: doc?.monthlyRevenue ?? null,
    ttm: doc?.ttm ?? null,
    avgPrice: doc?.avgPrice ?? null,
    avgVolume: doc?.avgVolume ?? null,
    avgFbaSellers: doc?.avgFbaSellers ?? null,
    avgSellers: doc?.avgSellers ?? null,
    dominantSellerName: doc?.dominantSeller?.name ?? null,
    dominantSellerCountry: doc?.dominantSeller?.country ?? null,
    dominantSellerBrandCoverage: doc?.dominantSellerBrandCoverage ?? null,
    monthlyUnitsSold: doc?.monthlyUnitsSold ?? null,
    amazonIsr: doc?.amazonIsr ?? null,
    reviewRating: doc?.reviewRating ?? null,
    totalReviews: doc?.totalReviews ?? null,
    momGrowth: doc?.momGrowth ?? null,
    momGrowth12: doc?.momGrowth12 ?? null,
    totalProducts: doc?.totalProducts ?? null,
    hasStorefront: doc?.hasStorefront ?? null,
    avgInStockRate90Day: doc?.avgInStockRate90Day ?? null,
    avgBuyBoxSuppression45Day: doc?.avgBuyBoxSuppression45Day ?? null,
    totalEstFbaFees30Day: doc?.totalEstFbaFees30Day ?? null,
    id: doc?.id ?? null,
    dominantSellerAmazonSellerId: doc?.dominantSeller?.amazonSellerId ?? null
  };
}

async function flushBulk(ops) {
  if (!ops.length) return;
  await SmartScoutDedupedModel.collection.bulkWrite(ops, { ordered: false });
  ops.length = 0;
}

async function processSellers() {
  console.log(`${nowIso()} | Dedupe step: sellers -> smartScout_deduped`);

  const cursor = SmartScoutV2Model.find({ amazonSellerId: { $exists: true, $ne: null } }).lean().cursor();
  const ops = [];
  let processed = 0;

  for await (const doc of cursor) {
    const amazonSellerId = doc?.amazonSellerId;
    if (!amazonSellerId) continue;

    ops.push({
      updateOne: {
        filter: { _id: amazonSellerId },
        update: {
          $set: {
            amazonSellerId,
            hasSeller: true,
            seller: pickSellerFields(doc)
          },
          $setOnInsert: { createdAt: new Date() },
          $currentDate: { updatedAt: true }
        },
        upsert: true
      }
    });

    processed++;
    if (ops.length >= BULK_BATCH) await flushBulk(ops);

    if (processed % LOG_EVERY === 0) {
      console.log(`${nowIso()} | sellers processed=${processed}`);
    }
  }

  await flushBulk(ops);
  console.log(`${nowIso()} | sellers done processed=${processed}`);
}

async function processBrands() {
  console.log(`${nowIso()} | Dedupe step: brands -> smartScout_deduped`);

  const cursor = SmartScoutBrandModel.find({ 'dominantSeller.amazonSellerId': { $exists: true, $ne: null } })
    .lean()
    .cursor();
  const ops = [];
  let processed = 0;

  for await (const doc of cursor) {
    const amazonSellerId = doc?.dominantSeller?.amazonSellerId;
    const brandId = doc?.id;
    if (!amazonSellerId) continue;

    const brandSubset = pickBrandFields(doc);
    const brandEntry = {
      brandId: brandId ?? null,
      ...brandSubset
    };

    // Use an update pipeline so we can dedupe within the `brands` array by `brandId`.
    // If brandId is null/undefined, we just append.
    const update = [
      {
        $set: {
          amazonSellerId,
          hasBrand: true,
          createdAt: { $ifNull: ['$createdAt', '$$NOW'] },
          updatedAt: '$$NOW'
        }
      },
      {
        $set: {
          brands: {
            $let: {
              vars: {
                existing: { $ifNull: ['$brands', []] }
              },
              in:
                brandId !== null && brandId !== undefined
                  ? {
                      $concatArrays: [
                        {
                          $filter: {
                            input: '$$existing',
                            as: 'b',
                            cond: { $ne: ['$$b.brandId', brandId] }
                          }
                        },
                        [brandEntry]
                      ]
                    }
                  : { $concatArrays: ['$$existing', [brandEntry]] }
            }
          },
          lastBrand: brandEntry
        }
      }
    ];

    ops.push({
      updateOne: {
        filter: { _id: amazonSellerId },
        update,
        upsert: true
      }
    });

    processed++;
    if (ops.length >= BULK_BATCH) await flushBulk(ops);

    if (processed % LOG_EVERY === 0) {
      console.log(`${nowIso()} | brands processed=${processed}`);
    }
  }

  await flushBulk(ops);
  console.log(`${nowIso()} | brands done processed=${processed}`);
}

async function setKindField() {
  console.log(`${nowIso()} | Dedupe step: set kind=seller/brand/both`);

  await SmartScoutDedupedModel.collection.updateMany(
    { hasSeller: true, hasBrand: true },
    { $set: { kind: 'both' } }
  );
  await SmartScoutDedupedModel.collection.updateMany(
    { hasSeller: true, $or: [{ hasBrand: { $exists: false } }, { hasBrand: false }] },
    { $set: { kind: 'seller' } }
  );
  await SmartScoutDedupedModel.collection.updateMany(
    { hasBrand: true, $or: [{ hasSeller: { $exists: false } }, { hasSeller: false }] },
    { $set: { kind: 'brand' } }
  );
}

async function backfillMissingSellersFromV1() {
  console.log(`${nowIso()} | Backfill step: missing sellers from v1 collection smartscout | lookupBatch=${LOOKUP_BATCH}`);

  // Exactly as requested: query for missing seller object.
  // Also include a couple extra null-ish cases so it catches more.
  const cursor = SmartScoutDedupedModel.find({
    amazonSellerId: { $exists: true, $ne: null },
    $or: [{ seller: { $exists: false } }, { seller: null }, { hasSeller: { $ne: true } }]
  })
    .select({ amazonSellerId: 1, hasBrand: 1 })
    .lean()
    .cursor();

  let scanned = 0;
  let updated = 0;
  let notFound = 0;
  const pending = [];

  async function flush() {
    if (!pending.length) return;

    const batch = pending.splice(0, pending.length);
    const ids = batch.map((d) => d.amazonSellerId).filter(Boolean);
    if (!ids.length) return;

    const legacyDocs = await SmartScoutV1Model.find({ amazonSellerId: { $in: ids } }).lean();
    const byId = new Map(legacyDocs.map((d) => [d.amazonSellerId, d]));

    const ops = [];
    for (const item of batch) {
      const amazonSellerId = item.amazonSellerId;
      const legacy = byId.get(amazonSellerId);
      if (!legacy) {
        notFound++;
        continue;
      }

      const kind = item?.hasBrand ? 'both' : 'seller';
      ops.push({
        updateOne: {
          filter: { _id: amazonSellerId },
          update: {
            $set: {
              amazonSellerId,
              hasSeller: true,
              kind,
              seller: pickSellerFields(legacy)
            },
            $currentDate: { updatedAt: true }
          }
        }
      });
      updated++;
    }

    if (ops.length) {
      await SmartScoutDedupedModel.collection.bulkWrite(ops, { ordered: false });
    }
  }

  for await (const doc of cursor) {
    scanned++;
    pending.push(doc);
    if (pending.length >= LOOKUP_BATCH) await flush();

    if (scanned % LOG_EVERY === 0) {
      console.log(`${nowIso()} | backfill scanned=${scanned} updated=${updated} notFound=${notFound}`);
    }
  }

  await flush();
  console.log(`${nowIso()} | backfill done scanned=${scanned} updated=${updated} notFound=${notFound}`);
}

async function main() {
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');

  await mongoose.connect(mongoUri);

  await processSellers();
  await processBrands();
  await setKindField();

  if (BACKFILL_MISSING_SELLERS) {
    await backfillMissingSellersFromV1();
    // Recompute kind in case backfill changed hasSeller.
    await setKindField();
  }

  console.log(`${nowIso()} | Dedupe completed`);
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
