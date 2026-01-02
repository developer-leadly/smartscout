import 'dotenv/config';
import mongoose from 'mongoose';
import { SmartScoutModel } from '../models/smartscout.js';
import { RecordModel } from '../models/record.js';

const BATCH_SIZE = Number(process.env.SYNC_BATCH_SIZE || 1000);
const LOG_EVERY = Number(process.env.SYNC_LOG_EVERY || 10000);

function nowIso() {
  return new Date().toISOString();
}

function normalizeName(name) {
  const trimmed = String(name || '').trim();
  return trimmed ? trimmed : null;
}

function addToLookup(map, value, storeDoc) {
  const key = normalizeName(value);
  if (!key) return;
  if (!map.has(key)) map.set(key, storeDoc);
}

function pickDomain(storeleadsDoc) {
  const tld1 = typeof storeleadsDoc?.tld1 === 'string' && storeleadsDoc.tld1.trim() ? storeleadsDoc.tld1.trim() : null;
  if (tld1) return tld1;
  const platformDomain =
    typeof storeleadsDoc?.platform_domain === 'string' && storeleadsDoc.platform_domain.trim() ? storeleadsDoc.platform_domain.trim() : null;
  return platformDomain;
}

async function main() {
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');

  await mongoose.connect(mongoUri);

  const start = Date.now();
  let processed = 0;
  let matched = 0;
  let updated = 0;

  let lastId = null;
  let batch = 0;

  console.log(`${nowIso()} | Sync starting (full scan) | batchSize=${BATCH_SIZE}`);

  while (true) {
    batch++;
    const batchStart = Date.now();
    const filter = lastId ? { _id: { $lt: lastId } } : {};

    const smartDocs = await SmartScoutModel.find(filter)
      .sort({ _id: -1 })
      .limit(BATCH_SIZE)
      .select({ name: 1 })
      .lean();

    if (!smartDocs.length) {
      console.log(`${nowIso()} | No more SmartScout docs to sync; stopping.`);
      break;
    }

    lastId = smartDocs[smartDocs.length - 1]._id;

    console.log(`${nowIso()} | Batch ${batch} | fetched=${smartDocs.length} | lastId=${lastId}`);

    const names = [];
    const seen = new Set();
    for (const doc of smartDocs) {
      const n = normalizeName(doc?.name);
      if (!n) continue;
      if (seen.has(n)) continue;
      seen.add(n);
      names.push(n);
    }

    console.log(`${nowIso()} | Batch ${batch} | uniqueNames=${names.length}`);

    // Single batched lookup into StoreLeads (match on name OR title).
    const storeLookupStart = Date.now();
    const storeDocs = names.length
      ? await RecordModel.find({ $or: [{ name: { $in: names } }, { title: { $in: names } }] })
          .select({ name: 1, title: 1, tld1: 1, platform_domain: 1 })
          .lean()
      : [];

    console.log(
      `${nowIso()} | Batch ${batch} | storeleadsHits=${storeDocs.length} | lookupMs=${Date.now() - storeLookupStart}`
    );

    const storeByName = new Map();
    for (const sd of storeDocs) {
      // Keep the first occurrence per key.
      addToLookup(storeByName, sd?.name, sd);
      addToLookup(storeByName, sd?.title, sd);
    }

    const ops = [];
    let batchMatched = 0;
    let batchNoMatch = 0;
    let batchEmptyName = 0;

    for (const doc of smartDocs) {
      processed++;

      const smartName = normalizeName(doc?.name);
      if (!smartName) {
        batchEmptyName++;
        ops.push({
          updateOne: {
            filter: { _id: doc._id },
            update: { $set: { foundInStoreLeadsDB: false } }
          }
        });
        continue;
      }

      const store = storeByName.get(smartName);
      if (!store) {
        batchNoMatch++;
        ops.push({
          updateOne: {
            filter: { _id: doc._id },
            update: { $set: { foundInStoreLeadsDB: false } }
          }
        });
        continue;
      }

      matched++;
      batchMatched++;
      const companyDomain = pickDomain(store);

      // Only set companyDomain if we actually have one, to avoid overwriting Clearbit values with null.
      const $set = companyDomain
        ? { foundInStoreLeadsDB: true, companyDomain }
        : { foundInStoreLeadsDB: true };

      ops.push({
        updateOne: {
          filter: { _id: doc._id },
          update: { $set }
        }
      });
    }

    if (ops.length) {
      try {
        const res = await SmartScoutModel.bulkWrite(ops, { ordered: false });
        const n =
          typeof res?.modifiedCount === 'number'
            ? res.modifiedCount
            : typeof res?.nModified === 'number'
              ? res.nModified
              : ops.length;
        updated += n;
        console.log(
          `${nowIso()} | Batch ${batch} | ops=${ops.length} | modified=${n} | matched=${batchMatched} noMatch=${batchNoMatch} emptyName=${batchEmptyName} | batchMs=${Date.now() - batchStart}`
        );
      } catch (err) {
        console.warn(`${nowIso()} | bulkWrite failed | ops=${ops.length} | ${err?.message || err}`);
      }
    }

    if (processed % LOG_EVERY === 0) {
      const elapsedSec = (Date.now() - start) / 1000;
      const perSec = (processed / Math.max(elapsedSec, 1)).toFixed(2);
      console.log(`${nowIso()} | Progress processed=${processed} updated=${updated} matched=${matched} | avg=${perSec} docs/sec`);
    }
  }

  const elapsedSec = (Date.now() - start) / 1000;
  const perSec = (processed / Math.max(elapsedSec, 1)).toFixed(2);
  console.log(`${nowIso()} | Completed sync | processed=${processed} updated=${updated} matched=${matched} | avg=${perSec} docs/sec`);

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
