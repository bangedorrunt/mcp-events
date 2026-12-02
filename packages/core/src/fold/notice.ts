/**
 * NoticeFold: the delivery notice queue as a pure fold (Phase B step 1).
 *
 * The delivery fold emits `notify.text` commands; this fold is where they
 * accumulate. Bounded queue, drop-oldest, take clears: `notice.queued`
 * appends silently (evicting the oldest beyond capacity), `notices.taken`
 * emits everything and clears. No clocks, no randomness, no I/O — replaying
 * a message log yields identical commands.
 */

export type NoticeModel = {
  pending: string[];
  capacity: number;
};

export type NoticeMsg =
  | {type: 'notice.queued'; text: string}
  | {type: 'notices.taken'};

export type NoticeCmd = {type: 'notify.emit'; texts: string[]};

/** Bounded notice queue; default capacity keeps warning bursts small. */
export const NOTICE_DEFAULT_CAPACITY = 100;

export function createNotices(capacity: number = NOTICE_DEFAULT_CAPACITY): NoticeModel {
  return {pending: [], capacity: Math.max(1, Math.floor(capacity))};
}

export function initialNotices(): NoticeModel {
  return createNotices();
}

export function noticeFold(
  model: NoticeModel,
  msg: NoticeMsg,
): {model: NoticeModel; cmds: NoticeCmd[]} {
  switch (msg.type) {
    case 'notice.queued': {
      const pending = [...model.pending, msg.text];
      while (pending.length > model.capacity) pending.shift();
      return {model: {...model, pending}, cmds: []};
    }
    case 'notices.taken': {
      if (model.pending.length === 0) return {model, cmds: []};
      return {model: {...model, pending: []}, cmds: [{type: 'notify.emit', texts: model.pending}]};
    }
  }
}
