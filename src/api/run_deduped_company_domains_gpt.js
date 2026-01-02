import 'dotenv/config';
import mongoose from 'mongoose';
import pLimit from 'p-limit';
import OpenAI from 'openai';
import path from 'path';
import { fileURLToPath } from 'url';

import { SmartScoutDedupedModel } from '../models/smartscout_deduped.js';

const MODEL = 'gpt-4.1-mini';

const BATCH_SIZE = Number(process.env.DEDUPED_DOMAIN_GPT_BATCH_SIZE || 500);
const CONCURRENCY = Number(process.env.DEDUPED_DOMAIN_GPT_CONCURRENCY || 100);
const LOG_EVERY = Number(process.env.DEDUPED_DOMAIN_GPT_LOG_EVERY || 25);

const FORCE_RETRY = process.env.DEDUPED_DOMAIN_GPT_FORCE_RETRY === 'true';

// Cost tracking (set these in env to get $ estimates in logs).
// Example (numbers are USD per 1M tokens):
// OPENAI_INPUT_COST_PER_1M=0.15
// OPENAI_OUTPUT_COST_PER_1M=0.60
function defaultPricingPer1M(model) {
  // Source: OpenAI pricing tables (prices per 1M tokens). Values can change; env vars override.
  switch (model) {
    case 'gpt-4.1-mini':
      return { input: 0.4, output: 0.1 };
    default:
      return { input: 0, output: 0 };
  }
}

const DEFAULT_PRICING = defaultPricingPer1M(MODEL);
const INPUT_COST_PER_1M = Number(process.env.OPENAI_INPUT_COST_PER_1M ?? DEFAULT_PRICING.input);
const OUTPUT_COST_PER_1M = Number(process.env.OPENAI_OUTPUT_COST_PER_1M ?? DEFAULT_PRICING.output);

function nowIso() {
  return new Date().toISOString();
}

function normalizeText(v) {
  const s = String(v ?? '').trim();
  return s ? s : null;
}

function normalizeDomain(raw) {
  const s = String(raw ?? '').trim().toLowerCase();
  if (!s) return null;

  // Model is instructed to return just the domain, but normalize defensively.
  const cleaned = s
    .replace(/^https?:\/\//, '')
    .replace(/^www\./, '')
    .split(/[\/\?#]/)[0]
    .trim();

  if (!cleaned) return null;

  // Very lightweight validation: must contain a dot and only allowed chars.
  if (!/^[a-z0-9.-]+\.[a-z]{2,}$/.test(cleaned)) return null;

  return cleaned;
}

function buildAddress(doc) {
  const street = normalizeText(doc?.seller?.street);
  const city = normalizeText(doc?.seller?.city);
  const state = normalizeText(doc?.seller?.state);
  const zipCode = normalizeText(doc?.seller?.zipCode);
  const country = normalizeText(doc?.seller?.country);

  const parts = [street, city, state, zipCode, country].filter(Boolean);
  return parts.length ? parts.join(', ') : null;
}

function buildCompanyName(doc) {
  // Must include these fields (you requested): businessName + name.
  // Prefer businessName if present, else name.
  return normalizeText(doc?.seller?.businessName) || normalizeText(doc?.seller?.name) || null;
}

function buildLinkedInUrl(doc) {
  // If you later store a linkedin url anywhere in the record, add it here.
  return normalizeText(doc?.linkedin_url) || normalizeText(doc?.seller?.linkedin_url) || null;
}

function buildPromptInstructions() {
  return `You are given:\n- company_name:\n- address:\n- linkedin_url:\nGoal: Return the company’s official ROOT DOMAIN only (e.g., example.com).\nRules:\n- Output ONLY the domain. No protocol, no “www.”, no paths, no text.\n- Lowercase the result.\n- If you cannot determine a domain with high confidence, output exactly: purple\nProcedure:\n1) Try to find the official website:\n- Use company_name, address, and/or linkedin_url to identify the company.\n- Prefer the website listed on the LinkedIn company page when available.\n- Otherwise, select the site that is clearly the official brand site (contact/about pages, matching name/location, consistent branding).\n- Return the registrable root domain.\n2) Cleaning:\n- Strip protocol (http/https), “www.”, tracking parameters, and trailing slashes.\n- Output only the root like: example.com\n4) If still uncertain, output: purple\nExamples:\nInput email: chris@leadlypro.io → leadlypro.io\nInput company_name: clay → clay.com`;
}

function buildModelInput({ companyName, address, linkedinUrl, amazonSellerId }) {
  // Keep it simple + explicit to match your prompt.
  return `company_name: ${companyName || ''}\naddress: ${address || ''}\nlinkedin_url: ${linkedinUrl || ''}\namazonSellerId: ${amazonSellerId || ''}`;
}

function extractOutputText(response) {
  // Prefer the convenience field if present.
  const direct = response?.output_text;
  if (typeof direct === 'string' && direct.trim()) return direct.trim();

  // Fallback: scan the structured output.
  const out = response?.output;
  if (!Array.isArray(out)) return null;

  for (const item of out) {
    const content = item?.content;
    if (!Array.isArray(content)) continue;
    for (const c of content) {
      const text = c?.text;
      if (typeof text === 'string' && text.trim()) return text.trim();
    }
  }

  return null;
}

function extractUsage(response) {
  const usage = response?.usage;
  if (!usage || typeof usage !== 'object') return { input: 0, output: 0, total: 0 };

  // Responses API typically returns these; fall back safely.
  const input = Number(usage.input_tokens || usage.prompt_tokens || 0);
  const output = Number(usage.output_tokens || usage.completion_tokens || 0);
  const total = Number(usage.total_tokens || input + output || 0);

  return {
    input: Number.isFinite(input) ? input : 0,
    output: Number.isFinite(output) ? output : 0,
    total: Number.isFinite(total) ? total : 0
  };
}

function computeCostUSD({ inputTokens, outputTokens }) {
  const inputCost = (inputTokens / 1_000_000) * INPUT_COST_PER_1M;
  const outputCost = (outputTokens / 1_000_000) * OUTPUT_COST_PER_1M;
  return inputCost + outputCost;
}

function fmtMoneyUSD(v) {
  if (!Number.isFinite(v)) return '$0.00';
  // show more precision for tiny spends
  return v < 1 ? `$${v.toFixed(4)}` : `$${v.toFixed(2)}`;
}

function buildBaseEligibilityAnd() {
  return [
    { seller: { $exists: true } },
    { companyDomainClearbit: { $exists: true, $nin: [null, ''] } },
    { $or: [{ companyDomain: { $exists: false } }, { companyDomain: null }, { companyDomain: '' }] },
    ...(FORCE_RETRY ? [] : [{ $or: [{ companyDomainAiFetchedAt: { $exists: false } }, { companyDomainAiFetchedAt: null }] }])
  ];
}

export async function runGptDomainBackfill() {
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('Missing env MONGODB_URI');

  const apiKey = process.env.OPENAI_API_KEY;
  if (!apiKey) throw new Error('Missing env OPENAI_API_KEY');

  const openAIClient = new OpenAI({ apiKey });

  await mongoose.connect(mongoUri);

  const instructions = buildPromptInstructions();
  const limit = pLimit(Math.max(1, CONCURRENCY));

  let processed = 0;
  let updated = 0;
  let purple = 0;
  let invalid = 0;
  let apiErrors = 0;

  let inputTokens = 0;
  let outputTokens = 0;
  let totalTokens = 0;

  let lastId = null;

  const baseAnd = buildBaseEligibilityAnd();
  const eligibleTotal = await SmartScoutDedupedModel.countDocuments({ $and: baseAnd });

  console.log(
    `${nowIso()} | GPT domain backfill starting | model=${MODEL} batchSize=${BATCH_SIZE} concurrency=${CONCURRENCY} forceRetry=${FORCE_RETRY} | pricingPer1M: in=${INPUT_COST_PER_1M} out=${OUTPUT_COST_PER_1M}`
  );

  console.log(`${nowIso()} | Eligible docs (initial count) = ${eligibleTotal}`);

  console.log('FORCE_RETRY ' + FORCE_RETRY);
  while (true) {
    const filter = {
      $and: [
        ...baseAnd,
        ...(lastId ? [{ _id: { $gt: lastId } }] : []),
      ]
    };

    console.log(`${nowIso()} | Query ${JSON.stringify(filter)}`);

    const docs = await SmartScoutDedupedModel.find(filter)
      .sort({ _id: 1 })
      .limit(BATCH_SIZE)
      .select({ _id: 1, amazonSellerId: 1, seller: 1, companyDomain: 1 })
      .lean();

    if (!docs.length) {
      console.log(`${nowIso()} | No more docs eligible for GPT domain backfill; stopping.`);
      break;
    }

    // Advance the cursor immediately so we always move forward even if some docs in this batch hit API errors.
    lastId = docs[docs.length - 1]._id;

    const ops = [];

    const tasks = docs.map((doc) =>
      limit(async () => {
        processed++;

        const docId = normalizeText(doc?._id);
        const amazonSellerId = normalizeText(doc?.amazonSellerId) || docId;
        const companyName = buildCompanyName(doc);
        const address = buildAddress(doc);
        const linkedinUrl = buildLinkedInUrl(doc);

        if (!docId) return;

        try {
          const input = buildModelInput({ companyName, address, linkedinUrl, amazonSellerId });

          const request = {
            model: MODEL,
            instructions,
            input,
            max_output_tokens: 180
          };

          const response = await openAIClient.responses.create(request);

          const usage = extractUsage(response);
          inputTokens += usage.input;
          outputTokens += usage.output;
          totalTokens += usage.total;

          const text = extractOutputText(response);
          const raw = normalizeText(text);

          const fetchedAt = new Date();

          if (!raw) {
            invalid++;
            ops.push({
              updateOne: {
                filter: { _id: docId },
                update: {
                  $set: {
                    companyDomainAiModel: MODEL,
                    companyDomainAiRaw: null,
                    companyDomainAiFetchedAt: fetchedAt
                  }
                }
              }
            });
            return;
          }

          if (raw.toLowerCase() === 'purple') {
            purple++;
            ops.push({
              updateOne: {
                filter: { _id: docId },
                update: {
                  $set: {
                    companyDomainAiModel: MODEL,
                    companyDomainAiRaw: 'purple',
                    companyDomainAiFetchedAt: fetchedAt
                  }
                }
              }
            });
            return;
          }

          const domain = normalizeDomain(raw);
          if (!domain) {
            invalid++;
            ops.push({
              updateOne: {
                filter: { _id: docId },
                update: {
                  $set: {
                    companyDomainAiModel: MODEL,
                    companyDomainAiRaw: raw,
                    companyDomainAiFetchedAt: fetchedAt
                  }
                }
              }
            });
            return;
          }

          // Only set companyDomain if it is still missing (safe to re-run).
          ops.push({
            updateOne: {
              filter: {
                _id: docId,
                $or: [{ companyDomain: { $exists: false } }, { companyDomain: null }, { companyDomain: '' }]
              },
              update: {
                $set: {
                  companyDomain: domain,
                  companyDomainSource: 'openai',
                  companyDomainQuery: companyName,
                  companyDomainFetchedAt: fetchedAt,
                  companyDomainAiModel: MODEL,
                  companyDomainAiRaw: raw,
                  companyDomainAiFetchedAt: fetchedAt
                }
              }
            }
          });
        } catch (err) {
          apiErrors++;
          console.warn(
            `${nowIso()} | OpenAI failed | _id=${doc?._id} amazonSellerId=${amazonSellerId} | ${err?.message || err}`
          );
          // Intentionally do NOT mark fetchedAt on API error so it remains eligible for retry.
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
      const spent = computeCostUSD({ inputTokens, outputTokens });
      console.log(
        `${nowIso()} | Progress processed=${processed} updated=${updated} purple=${purple} invalid=${invalid} apiErrors=${apiErrors} | tokens: in=${inputTokens} out=${outputTokens} total=${totalTokens} | spent≈${fmtMoneyUSD(spent)}`
      );
    }
  }

  const spent = computeCostUSD({ inputTokens, outputTokens });
  console.log(
    `${nowIso()} | GPT domain backfill done | processed=${processed} updated=${updated} purple=${purple} invalid=${invalid} apiErrors=${apiErrors} | tokens: in=${inputTokens} out=${outputTokens} total=${totalTokens} | spent≈${fmtMoneyUSD(spent)}`
  );

  await mongoose.disconnect();
}

function isDirectRun() {
  const entry = process.argv?.[1];
  if (!entry) return false;
  return path.resolve(entry) === fileURLToPath(import.meta.url);
}

if (isDirectRun()) {
  runGptDomainBackfill().catch(async (err) => {
    console.error(`${nowIso()} | Fatal error:`, err);
    try {
      await mongoose.disconnect();
    } catch {
      // ignore
    }
    process.exit(1);
  });
}
