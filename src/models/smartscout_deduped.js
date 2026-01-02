import { Schema, model } from 'mongoose';

const SmartScoutDedupedSchema = new Schema(
  {
    // We use amazonSellerId as the document _id.
    _id: { type: String }
  },
  {
    timestamps: true,
    strict: false,
    collection: 'smartScout_deduped'
  }
);

export const SmartScoutDedupedModel = model('smartScout_deduped', SmartScoutDedupedSchema);
