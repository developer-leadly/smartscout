import 'dotenv/config';

const API_BASE = process.env.STORELEADS_API_BASE || 'https://storeleads.app/json/api/v1/all/domain/';
const API_TOKEN = process.env.STORELEADS_API_TOKEN;
const PAGE_SIZE = Number(process.env.PAGE_SIZE || 50);
const MAX_CALLS_PER_SEC = Number(process.env.MAX_CALLS_PER_SEC || 2);
const MIN_INTERVAL_MS = Math.max(1000 / Math.max(1, MAX_CALLS_PER_SEC), 1);

let lastCallAt = 0;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

if (!API_TOKEN) {
  throw new Error('Missing env STORELEADS_API_TOKEN');
}

async function callApi(cursor = '') {
  const now = Date.now();
  const elapsed = now - lastCallAt;
  if (elapsed < MIN_INTERVAL_MS) {
    await sleep(MIN_INTERVAL_MS - elapsed);
  }
  const url = new URL(API_BASE);
  if (cursor) url.searchParams.set('cursor', cursor);
  // Request larger pages if supported by the API
  if (PAGE_SIZE) {
    url.searchParams.set('page_size', String(PAGE_SIZE));
  }
  const maxRetries = 3;
  let attempt = 0;
  let lastErr;
  while (attempt < maxRetries) {
    try {
      const res = await fetch(url.toString(), {
        method: 'GET',
        headers: {
          Accept: 'application/json',
          'Content-Type': 'application/json',
          Authorization: `Bearer ${API_TOKEN}`
        }
      });
      lastCallAt = Date.now();
      if (!res.ok) {
        const body = await res.text();
        throw new Error(`API ${res.status} ${res.statusText}: ${body}`);
      }
      return res.json();
    } catch (err) {
      lastErr = err;
      attempt++;
      if (attempt >= maxRetries) break;
      // Exponential backoff with jitter (base 500ms)
      const backoff = 500 * Math.pow(2, attempt - 1);
      const jitter = Math.floor(Math.random() * 200);
      await sleep(backoff + jitter);
    }
  }
  throw lastErr;
}

export async function* iteratePages(startCursor = '') {
  let cursor = startCursor;
  while (true) {
    const data = await callApi(cursor);
    const items = Array.isArray(data?.domains) ? data.domains : Array.isArray(data) ? data : [];
    for (const doc of items) yield doc;
    const next = data?.next_cursor || null;
    if (!next) break;
    cursor = next;
  }
}
