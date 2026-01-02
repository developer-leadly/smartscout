import { Schema, model } from 'mongoose';

const RecordSchema = new Schema({}, { timestamps: true, strict: false });

export const RecordModel = model('storeleads_records_2', RecordSchema);
