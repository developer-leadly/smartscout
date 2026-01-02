import { Schema, model } from 'mongoose';

const SmartScoutBrandSchema = new Schema(
  {},
  {
    timestamps: true,
    strict: false,
    collection: 'smartscout-brand'
  }
);

export const SmartScoutBrandModel = model('smartscout-brand', SmartScoutBrandSchema);
