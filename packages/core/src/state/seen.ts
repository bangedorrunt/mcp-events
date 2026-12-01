import type { SeenFileV1 } from "./types.js";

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
export function createSeenSet(_max?: number, _ids?: readonly string[]): SeenSet {
  throw new Error("NotImplemented: createSeenSet");
}

/** Parse/validate a SeenFileV1. */
export function parseSeenFile(_raw: unknown, _maxDefault?: number): SeenFileV1 {
  throw new Error("NotImplemented: parseSeenFile");
}
