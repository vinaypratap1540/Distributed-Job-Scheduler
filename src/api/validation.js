import { JOB_TYPES } from '../handlers/index.js';

export const PRIORITIES = { low: 1, normal: 2, high: 3 };

export class HttpError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

export function parseJobSpec(body) {
  const { type, payload = {}, priority = 'normal', maxAttempts = 5 } = body ?? {};
  if (!JOB_TYPES.includes(type)) throw new HttpError(400, `type must be one of: ${JOB_TYPES.join(', ')}`);
  if (typeof payload !== 'object' || payload === null || Array.isArray(payload)) throw new HttpError(400, 'payload must be an object');
  if (!Object.hasOwn(PRIORITIES, priority)) throw new HttpError(400, 'priority must be low, normal or high');
  if (!Number.isInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 25) throw new HttpError(400, 'maxAttempts must be an integer from 1 to 25');
  return { type, payload, priority: PRIORITIES[priority], maxAttempts };
}

export function parseRunAt(value) {
  if (value === undefined) return undefined;
  const date = new Date(value);
  if (typeof value !== 'string' || Number.isNaN(date.getTime())) throw new HttpError(400, 'runAt must be an ISO 8601 date string');
  return date;
}
