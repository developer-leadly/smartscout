import 'dotenv/config';
import mongoose from 'mongoose';
import { iteratePages } from './fetch.js';
import { RecordModel } from '../models/record.js';

const BATCH_SIZE = Number(process.env.BATCH_SIZE || 1000);
const LOG_INTERVAL = Number(process.env.LOG_INTERVAL || 10000);

async function main() {
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');
  await mongoose.connect(mongoUri);

  let count = 0;
  let ops = [];
  const start = Date.now();
  console.log('starting import...');

  for await (const row of iteratePages('')) {
    const now = new Date();
    const filter = { name: row.name };
    const update = { ...row, source: 'storeleads', updatedAt: now };

    ops.push({ updateOne: { filter, update: { $set: update, $setOnInsert: { ingestedAt: now } }, upsert: true } });
    count++;

    if (ops.length >= BATCH_SIZE) {
      await RecordModel.bulkWrite(ops, { ordered: false });
      ops = [];
    }

    if (count % LOG_INTERVAL === 0) {
      const elapsedSec = (Date.now() - start) / 1000;
      const rate = (count / Math.max(elapsedSec, 1)).toFixed(2);
      console.log(`Processed ${count} | ${rate} docs/sec`);
    }
  }

  if (ops.length) {
    await RecordModel.bulkWrite(ops, { ordered: false });
  }

  const elapsedSec = (Date.now() - start) / 1000;
  const rate = (count / Math.max(elapsedSec, 1)).toFixed(2);
  console.log(`Completed. Total processed: ${count} | avg ${rate} docs/sec`);
  await mongoose.disconnect();
}

main().catch(async (err) => {
  console.error(err);
  try { await mongoose.disconnect(); } catch { }
  process.exit(1);
});
