import { Schema, model } from 'mongoose';
const SmartScoutSchema = new Schema({}, { timestamps: true, strict: false });

// Explicit models for the two collections we use.
// v2: populated by the SmartScout API import scripts.
export const SmartScoutV2Model = model('smartscout-v2', SmartScoutSchema, 'smartscout-v2');

// v1: legacy full sellers dataset (≈2.2M docs) used for backfills.
export const SmartScoutV1Model = model('smartscouts', SmartScoutSchema, 'smartscouts');

// Backward-compatible alias (existing code expects SmartScoutModel to be v2).
export const SmartScoutModel = SmartScoutV2Model;
