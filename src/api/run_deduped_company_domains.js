import 'dotenv/config';
import mongoose from 'mongoose';
import pLimit from 'p-limit';

import { SmartScoutDedupedModel } from '../models/smartscout_deduped.js';
import { RecordModel as RecordModelTemplate } from '../models/record.js';

const CLEARBIT_BASE_URL = 'https://autocomplete.clearbit.com/v1/companies/suggest?query=';

const BATCH_SIZE = Number(process.env.DEDUPED_DOMAIN_BATCH_SIZE || 1000);
const LOG_EVERY = Number(process.env.DEDUPED_DOMAIN_LOG_EVERY || 10000);

const REQUESTS_PER_SEC = Number(process.env.CLEARBIT_REQUESTS_PER_SEC || 600);
const MIN_INTERVAL_MS = Math.ceil(1000 / Math.max(REQUESTS_PER_SEC, 1));
const CONCURRENCY = Number(process.env.CLEARBIT_CONCURRENCY || 200);

let lastCallAt = 0;
let throttleChain = Promise.resolve();

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function nowIso() {
  return new Date().toISOString();
}

function normalizeName(name) {
  const trimmed = String(name || '').trim();
  return trimmed ? trimmed : null;
}

function pickDomain(storeleadsDoc) {
  const tld1 = typeof storeleadsDoc?.tld1 === 'string' && storeleadsDoc.tld1.trim() ? storeleadsDoc.tld1.trim() : null;
  if (tld1) return tld1;
  const platformDomain =
    typeof storeleadsDoc?.platform_domain === 'string' && storeleadsDoc.platform_domain.trim() ? storeleadsDoc.platform_domain.trim() : null;
  return platformDomain;
}

function buildMissingDomainFilter(lastId) {
  return {
    $and: [
      { seller: { $exists: true } },
      {
        $or: [{ companyDomain: { $exists: false } }, { companyDomain: null }, { companyDomain: '' }]
      },
      ...(lastId ? [{ _id: { $lt: lastId } }] : [])
    ]
  };
}

function pickCompanyNameForLookup(doc) {
  // Prefer businessName when present; fall back to seller name.
  return normalizeName(doc?.seller?.businessName) || normalizeName(doc?.seller?.name) || null;
}

function getClearbitQueries(doc) {
  const q1 = normalizeName(doc?.seller?.businessName);
  const q2 = normalizeName(doc?.seller?.name);
  const out = [];
  if (q1) out.push(q1);
  if (q2 && q2 !== q1) out.push(q2);
  return out;
}

async function throttle() {
  // Serialize throttling so multiple concurrent tasks still respect a global RPS.
  throttleChain = throttleChain.then(async () => {
    const now = Date.now();
    const elapsed = now - lastCallAt;
    if (elapsed < MIN_INTERVAL_MS) {
      await sleep(MIN_INTERVAL_MS - elapsed);
    }
    lastCallAt = Date.now();
  });

  await throttleChain;
}

async function callClearbitSuggest(companyName) {
  const q = String(companyName || '').trim();
  if (!q) return { domain: null, raw: [] };

  await throttle();

  const maxRetries = 4;
  let attempt = 0;
  let lastErr;

  while (attempt < maxRetries) {
    try {
      const url = `${CLEARBIT_BASE_URL}${encodeURIComponent(q)}`;
      const res = await fetch(url, { method: 'GET', headers: { Accept: 'application/json' } });

      if (!res.ok) {
        const body = await res.text();
        throw new Error(`Clearbit ${res.status} ${res.statusText}: ${body}`);
      }

      const data = await res.json();
      const arr = Array.isArray(data) ? data : [];
      const domainCandidate = arr[0]?.domain;
      const domain = typeof domainCandidate === 'string' && domainCandidate.trim() ? domainCandidate.trim() : null;

      return { domain, raw: arr };
    } catch (err) {
      lastErr = err;
      attempt++;
      if (attempt >= maxRetries) break;

      const backoffMs = 1000 * attempt;
      console.warn(`${nowIso()} | Clearbit error (attempt ${attempt}/${maxRetries}) | sleeping ${backoffMs}ms | ${err?.message || err}`);
      await sleep(backoffMs);
    }
  }

  throw lastErr;
}

async function main() {
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');

  const storeleadsUri = process.env.MONGODB_URI_STORELEAD;
  if (!storeleadsUri) throw new Error('Missing env MONGODB_URI_STORELEAD');

  await mongoose.connect(mongoUri);

  // Connect to Storeleads on a separate Mongo URI.
  const storeConn = await mongoose.createConnection(storeleadsUri).asPromise();
  const StoreleadsRecordModel = storeConn.model(
    RecordModelTemplate.modelName,
    RecordModelTemplate.schema,
    RecordModelTemplate.collection.name
  );

  const start = Date.now();
  let processed = 0;
  let updated = 0;
  let storeHits = 0;
  let storeUpdated = 0;
  let clearbitUpdated = 0;
  let clearbitNoMatch = 0;
  let apiErrors = 0;

  let lastId = null;
  let batch = 0;

  const limit = pLimit(Math.max(CONCURRENCY, 1));

  console.log(
    `${nowIso()} | Deduped companyDomain backfill starting | batchSize=${BATCH_SIZE} | clearbitRate=${REQUESTS_PER_SEC} req/sec | clearbitConcurrency=${CONCURRENCY}`
  );

  while (true) {
    batch++;
    const filter = buildMissingDomainFilter(lastId);

    const docs = await SmartScoutDedupedModel.find(filter)
      .sort({ _id: -1 })
      .limit(BATCH_SIZE)
      .select({ _id: 1, seller: 1, companyDomain: 1 })
      .lean();

    if (!docs.length) {
      console.log(`${nowIso()} | No more docs missing companyDomain; stopping.`);
      break;
    }

    lastId = docs[docs.length - 1]._id;

    // 1) Storeleads batch lookup
    const names = [];
    const seen = new Set();
    for (const doc of docs) {
      const n = pickCompanyNameForLookup(doc);
      if (!n) continue;
      if (seen.has(n)) continue;
      seen.add(n);
      names.push(n);
    }

    const storeDocs = names.length
      ? await StoreleadsRecordModel.find({ $or: [{ name: { $in: names } }, { title: { $in: names } }] })
          .select({ name: 1, title: 1, tld1: 1, platform_domain: 1 })
          .lean()
      : [];

    const storeByName = new Map();
    for (const sd of storeDocs) {
      const n1 = normalizeName(sd?.name);
      const n2 = normalizeName(sd?.title);
      if (n1 && !storeByName.has(n1)) storeByName.set(n1, sd);
      if (n2 && !storeByName.has(n2)) storeByName.set(n2, sd);
    }

    const ops = [];
    const toClearbit = [];

    for (const doc of docs) {
      processed++;

      const companyName = pickCompanyNameForLookup(doc);
      const store = companyName ? storeByName.get(companyName) : null;

      const storeDomain = store ? pickDomain(store) : null;

      if (store) storeHits++;

      if (storeDomain) {
        storeUpdated++;
        ops.push({
          updateOne: {
            filter: {
              _id: doc._id,
              $or: [{ companyDomain: { $exists: false } }, { companyDomain: null }, { companyDomain: '' }]
            },
            update: {
              $set: {
                companyDomain: storeDomain,
                companyDomainSource: 'storeleads',
                companyDomainQuery: companyName,
                companyDomainFetchedAt: new Date()
              }
            }
          }
        });
      } else {
        // fall back to clearbit (try both businessName and name)
        toClearbit.push({ _id: doc._id, queries: getClearbitQueries(doc) });
      }
    }

    // 2) Clearbit fallback (only for those not updated from Storeleads)
    const tasks = toClearbit.map((d) =>
      limit(async () => {
        const queries = Array.isArray(d.queries) ? d.queries.map((s) => String(s || '').trim()).filter(Boolean) : [];
        if (!queries.length) return;

        try {
          let domain = null;
          let usedQuery = null;

          for (const q of queries) {
            const res = await callClearbitSuggest(q);
            domain = res.domain;
            usedQuery = q;
            if (domain) break;
          }

          ops.push({
            updateOne: {
              filter: {
                _id: d._id,
                $or: [{ companyDomain: { $exists: false } }, { companyDomain: null }, { companyDomain: '' }]
              },
              update: {
                $set: {
                  companyDomain: domain,
                  companyDomainSource: 'clearbit',
                  companyDomainQuery: usedQuery,
                  companyDomainFetchedAt: new Date()
                }
              }
            }
          });

          clearbitUpdated++;
          if (!domain) clearbitNoMatch++;
        } catch (err) {
          apiErrors++;
          console.warn(`${nowIso()} | Clearbit failed | _id=${d._id} queries=${JSON.stringify(d.queries)} | ${err?.message || err}`);
          // Keep it eligible for retry by not setting any domain fields.
        }
      })
    );

    await Promise.allSettled(tasks);

    if (ops.length) {
      try {
        const res = await SmartScoutDedupedModel.collection.bulkWrite(ops, { ordered: false });
        const n =
          typeof res?.modifiedCount === 'number'
            ? res.modifiedCount
            : typeof res?.nModified === 'number'
              ? res.nModified
              : ops.length;
        updated += n;
      } catch (err) {
        console.warn(`${nowIso()} | bulkWrite failed | ops=${ops.length} | ${err?.message || err}`);
      }
    }

    if (processed % LOG_EVERY === 0) {
      const elapsedSec = (Date.now() - start) / 1000;
      const perSec = (processed / Math.max(elapsedSec, 1)).toFixed(2);
      console.log(
        `${nowIso()} | Progress processed=${processed} updated=${updated} storeUpdated=${storeUpdated} clearbitUpdated=${clearbitUpdated} clearbitNoMatch=${clearbitNoMatch} apiErrors=${apiErrors} | avg=${perSec} docs/sec`
      );
    }

    console.log(
      `${nowIso()} | Batch ${batch} done | fetched=${docs.length} ops=${ops.length} storeHits=${storeDocs.length} lastId=${lastId}`
    );
  }

  const elapsedSec = (Date.now() - start) / 1000;
  const perSec = (processed / Math.max(elapsedSec, 1)).toFixed(2);
  console.log(
    `${nowIso()} | Completed deduped companyDomain backfill | processed=${processed} updated=${updated} storeUpdated=${storeUpdated} clearbitUpdated=${clearbitUpdated} clearbitNoMatch=${clearbitNoMatch} apiErrors=${apiErrors} | avg=${perSec} docs/sec`
  );

  await storeConn.close();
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
