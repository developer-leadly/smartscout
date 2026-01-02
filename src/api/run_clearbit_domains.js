import 'dotenv/config';
import mongoose from 'mongoose';
import { SmartScoutModel } from '../models/smartscout.js';
import pLimit from 'p-limit';

const CLEARBIT_BASE_URL = 'https://autocomplete.clearbit.com/v1/companies/suggest?query=';

const REQUESTS_PER_SEC = Number(process.env.CLEARBIT_REQUESTS_PER_SEC || 600);
const MIN_INTERVAL_MS = Math.ceil(1000 / Math.max(REQUESTS_PER_SEC, 1));
const CONCURRENCY = Number(process.env.CLEARBIT_CONCURRENCY || 200);

const BATCH_SIZE = Number(process.env.BATCH_SIZE || 250);
const LOG_EVERY = Number(process.env.CLEARBIT_LOG_EVERY || 100);

let lastCallAt = 0;
let throttleChain = Promise.resolve();

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function nowIso() {
  return new Date().toISOString();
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
      const res = await fetch(url, {
        method: 'GET',
        headers: {
          Accept: 'application/json'
        }
      });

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

  await mongoose.connect(mongoUri);

  const start = Date.now();
  let processed = 0;
  let updated = 0;
  let noMatch = 0;
  let apiErrors = 0;

  let lastId = null;

  const limit = pLimit(Math.max(CONCURRENCY, 1));
  console.log(
    `${nowIso()} | Clearbit domain backfill starting | batchSize=${BATCH_SIZE} | rate=${REQUESTS_PER_SEC} req/sec | concurrency=${CONCURRENCY}`
  );

  while (true) {
    const filter = {
      $and: [
        {
          $or: [{ companyDomain: { $exists: false } }, { companyDomain: null }]
        },
        ...(lastId ? [{ _id: { $lt: lastId } }] : [])
      ]
    };

    const docs = await SmartScoutModel.find(filter)
      .sort({ _id: -1 })
      .limit(BATCH_SIZE)
      .select({ name: 1 })
      .lean();

    if (!docs.length) {
      console.log(`${nowIso()} | No more docs missing companyDomain; stopping.`);
      break;
    }

    // Since we're sorting descending, the last doc in this batch is the smallest _id.
    lastId = docs[docs.length - 1]._id;

    const ops = [];

    const tasks = docs.map((doc) =>
      limit(async () => {
        processed++;

        const name = doc?.name;
        const trimmed = String(name || '').trim();

        if (!trimmed) {
          ops.push({
            updateOne: {
              filter: { _id: doc._id },
              update: {
                $set: {
                  companyDomain: null,
                  companyDomainSource: 'clearbit',
                  companyDomainQuery: null,
                  companyDomainFetchedAt: new Date()
                }
              }
            }
          });
          noMatch++;
          return;
        }

        try {
          const { domain } = await callClearbitSuggest(trimmed);

          ops.push({
            updateOne: {
              filter: { _id: doc._id },
              update: {
                $set: {
                  companyDomain: domain,
                  companyDomainSource: 'clearbit',
                  companyDomainQuery: trimmed,
                  companyDomainFetchedAt: new Date()
                }
              }
            }
          });

          if (!domain) noMatch++;
        } catch (err) {
          apiErrors++;
          console.warn(`${nowIso()} | Clearbit failed | _id=${doc._id} name=${JSON.stringify(trimmed)} | ${err?.message || err}`);
          // Intentionally do NOT set companyDomain on API failure,
          // so the document remains eligible for retry on the next run.
        }
      })
    );

    await Promise.allSettled(tasks);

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
      } catch (err) {
        console.warn(`${nowIso()} | bulkWrite failed | ops=${ops.length} | ${err?.message || err}`);
      }
    }

    if (processed % LOG_EVERY === 0) {
      const elapsedSec = (Date.now() - start) / 1000;
      const perSec = (processed / Math.max(elapsedSec, 1)).toFixed(2);
      console.log(
        `${nowIso()} | Progress processed=${processed} updated=${updated} noMatch=${noMatch} apiErrors=${apiErrors} | avg=${perSec} docs/sec`
      );
    }
  }

  const elapsedSec = (Date.now() - start) / 1000;
  const perSec = (processed / Math.max(elapsedSec, 1)).toFixed(2);
  console.log(
    `${nowIso()} | Completed Clearbit domain backfill | processed=${processed} updated=${updated} noMatch=${noMatch} apiErrors=${apiErrors} | avg=${perSec} docs/sec`
  );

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
