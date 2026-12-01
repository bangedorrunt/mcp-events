import type { SeenFileV1 } from './types.js';

export interface SeenSet {
  readonly max: number;
  readonly size: number;
  has(eventId: string): boolean;
  /** Idempotent add. Evicts oldest FIFO when over max. Returns true when newly added. */
  mark(eventId: string): boolean;
  toJSON(): SeenFileV1;
  ids(): readonly string[];
}

/** Create a bounded FIFO seen set. */
export function createSeenSet(max = 8192, ids: readonly string[] = []): SeenSet {
  const limit = Math.max(1, Math.floor(max));
  const list: string[] = [];
  const set = new Set<string>();
  for (const id of ids) {
    if (typeof id !== 'string' || id.length === 0 || set.has(id)) continue;
    list.push(id);
    set.add(id);
  }
  while (list.length > limit) {
    const evicted = list.shift()!;
    set.delete(evicted);
  }
  return {
    get max() { return limit; },
    get size() { return list.length; },
    has(eventId: string) { return set.has(eventId); },
    mark(eventId: string) {
      if (set.has(eventId)) return false;
      list.push(eventId);
      set.add(eventId);
      while (list.length > limit) {
        const evicted = list.shift()!;
        set.delete(evicted);
      }
      return true;
    },
    toJSON(): SeenFileV1 { return {v: 1, max: limit, ids: [...list]}; },
    ids() { return list; },
  };
}

/** Parse/validate a SeenFileV1. */
export function parseSeenFile(raw: unknown, maxDefault = 8192): SeenFileV1 {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) throw new Error('InvalidState: seen file must be object');
  const obj = raw as any;
  if (obj.v !== 1) throw new Error(`InvalidState: unsupported seen version ${String(obj.v)}`);
  const max = typeof obj.max === 'number' && Number.isInteger(obj.max) && obj.max >= 1 ? obj.max : maxDefault;
  if (!Array.isArray(obj.ids) || !obj.ids.every((x: any) => typeof x === 'string')) {
    throw new Error('InvalidState: seen.ids must be string[]');
  }
  const ss = createSeenSet(max, obj.ids);
  return ss.toJSON();
}
