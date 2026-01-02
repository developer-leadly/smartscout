import 'dotenv/config';
import mongoose from 'mongoose';

import { SmartScoutDedupedModel } from '../models/smartscout_deduped.js';
import { SmartScoutV1Model } from '../models/smartscout.js';

const LOOKUP_BATCH = Number(process.env.SMARTSCOUT_BACKFILL_LOOKUP_BATCH || 500);
const BULK_BATCH = Number(process.env.SMARTSCOUT_BACKFILL_BULK_BATCH || 1000);
const EXPECTED_MISSING = Number(process.env.SMARTSCOUT_BACKFILL_EXPECTED_MISSING || 4782);

const SAMPLE_AMAZON_SELLER_ID = process.env.SMARTSCOUT_BACKFILL_SAMPLE_ID || 'A1X5IY65Y8K92P';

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

async function updateOneSeller(amazonSellerId) {
  const legacy = await SmartScoutV1Model.findOne({ amazonSellerId }).lean();
  if (!legacy) {
    console.warn(`${nowIso()} | sample legacy seller not found | amazonSellerId=${amazonSellerId}`);
    return { matched: 0, modified: 0 };
  }

  const res = await SmartScoutDedupedModel.collection.updateOne(
    { _id: amazonSellerId },
    {
      $set: {
        amazonSellerId,
        hasSeller: true,
        seller: pickSellerFields(legacy)
      },
      $currentDate: { updatedAt: true }
    }
  );

  console.log(
    `${nowIso()} | sample update complete | amazonSellerId=${amazonSellerId} matched=${res.matchedCount} modified=${res.modifiedCount}`
  );

  return { matched: res.matchedCount, modified: res.modifiedCount };
}

async function main() {
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');

  await mongoose.connect(mongoUri);

  // 1) Count missing sellers as requested.
  const missingFilter = {
    amazonSellerId: { $exists: true, $ne: null },
    seller: { $exists: false }
  };

  const missingCount = await SmartScoutDedupedModel.countDocuments(missingFilter);
  console.log(`${nowIso()} | missing seller count=${missingCount} | expected=${EXPECTED_MISSING}`);
  if (Number.isFinite(EXPECTED_MISSING) && missingCount !== EXPECTED_MISSING) {
    console.warn(`${nowIso()} | warning: missing count differs from expected`);
  }

  // 2) Demonstrate exact example query/update.
  if (SAMPLE_AMAZON_SELLER_ID) {
    await updateOneSeller(SAMPLE_AMAZON_SELLER_ID);
  }

  // 3) Bulk backfill remaining missing sellers.
  console.log(`${nowIso()} | bulk backfill starting | lookupBatch=${LOOKUP_BATCH} bulkBatch=${BULK_BATCH}`);

  const cursor = SmartScoutDedupedModel.find(missingFilter)
    .select({ amazonSellerId: 1, hasBrand: 1 })
    .lean()
    .cursor();

  let scanned = 0;
  let updated = 0;
  let notFound = 0;

  const pending = [];

  async function flushPending() {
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

      if (ops.length >= BULK_BATCH) {
        await SmartScoutDedupedModel.collection.bulkWrite(ops, { ordered: false });
        updated += ops.length;
        ops.length = 0;
      }
    }

    if (ops.length) {
      await SmartScoutDedupedModel.collection.bulkWrite(ops, { ordered: false });
      updated += ops.length;
    }
  }

  for await (const doc of cursor) {
    scanned++;
    pending.push(doc);
    if (pending.length >= LOOKUP_BATCH) await flushPending();

    if (scanned % 1000 === 0) {
      console.log(`${nowIso()} | progress scanned=${scanned} updatedOps=${updated} notFound=${notFound}`);
    }
  }

  await flushPending();

  console.log(`${nowIso()} | bulk backfill done | scanned=${scanned} updatedOps=${updated} notFound=${notFound}`);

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
