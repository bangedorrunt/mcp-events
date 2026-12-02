import {describe, expect, it} from 'vitest';
import type {NoticeCmd, NoticeModel, NoticeMsg} from '../../src/fold/notice.js';
import {createNotices, initialNotices, noticeFold} from '../../src/fold/notice.js';

function run(log: NoticeMsg[], start: NoticeModel = initialNotices()): {model: NoticeModel; cmds: NoticeCmd[][]} {
  let model = start;
  const cmds: NoticeCmd[][] = [];
  for (const msg of log) {
    const result = noticeFold(model, msg);
    model = result.model;
    cmds.push(result.cmds);
  }
  return {model, cmds};
}

describe('notice fold', () => {
  it('queues silently and emits everything on take, clearing the queue', () => {
    const {model, cmds} = run([
      {type: 'notice.queued', text: 'first'},
      {type: 'notice.queued', text: 'second'},
      {type: 'notices.taken'},
    ]);
    expect(cmds[0]).toEqual([]);
    expect(cmds[1]).toEqual([]);
    expect(cmds[2]).toEqual([{type: 'notify.emit', texts: ['first', 'second']}]);
    expect(model).toEqual({pending: [], capacity: 100});
  });

  it('drops oldest beyond capacity', () => {
    const start = createNotices(2);
    const {model, cmds} = run(
      [
        {type: 'notice.queued', text: 'a'},
        {type: 'notice.queued', text: 'b'},
        {type: 'notice.queued', text: 'c'},
        {type: 'notices.taken'},
      ],
      start,
    );
    expect(cmds[3]).toEqual([{type: 'notify.emit', texts: ['b', 'c']}]);
    expect(model.pending).toEqual([]);
  });

  it('take on an empty queue emits nothing', () => {
    const {model, cmds} = run([{type: 'notices.taken'}]);
    expect(cmds).toEqual([[]]);
    expect(model.pending).toEqual([]);
  });

  it('replays deterministically: same log, same commands', () => {
    const log: NoticeMsg[] = [
      {type: 'notice.queued', text: 'x'},
      {type: 'notices.taken'},
      {type: 'notices.taken'},
      {type: 'notice.queued', text: 'y'},
    ];
    const replay = (seed: NoticeModel): NoticeCmd[][] => {
      let model = seed;
      const out: NoticeCmd[][] = [];
      for (const msg of log) {
        const r = noticeFold(model, msg);
        model = r.model;
        out.push(r.cmds);
      }
      return out;
    };
    expect(replay(createNotices(3))).toEqual(replay(createNotices(3)));
  });
});
