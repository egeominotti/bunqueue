import { assertCondition as assert, type Check, queueName as q } from './check-support';

interface StreamChunkView {
  seq: number;
  event: string;
  data: unknown;
  timestamp: number;
}

interface StreamEventView {
  type: string;
  seq?: number;
  event?: string;
  data?: unknown;
  jobId?: string;
  state?: string;
  result?: unknown;
}

export const JOB_STREAM_CHECKS: Check[] = [
  {
    id: 'C22',
    title: 'worker job.stream() streams chunks with replay via GetJobStream and SubscribeJobStream',
    run: async (d, w) => {
      const queue = q('c22-stream');
      const { jobId } = await d.must('add', {
        queue,
        name: 'llm-stream',
        data: { prompt: 'hello' },
      });

      await d.must(
        'process',
        {
          queue,
          behavior: 'ok',
          result: 'Hello world',
          streamChunks: [
            { data: 'Hello', event: 'token' },
            { data: ' ', event: 'token' },
            { data: 'world', event: 'token' },
          ],
          until: { completed: 1 },
          timeoutMs: 20_000,
        },
        30_000
      );

      // Independent wire verification via GetJobStream
      const wireRes = await w.call({ cmd: 'GetJobStream', id: jobId, afterSeq: 0 });
      assert(wireRes.ok === true, `wire GetJobStream failed: ${JSON.stringify(wireRes)}`);
      const wireData = wireRes.data as {
        chunks: StreamChunkView[];
        closed: boolean;
        state?: string;
      };
      assert(wireData.closed === true, 'wire stream must be closed after completion');
      assert(wireData.state === 'completed', `expected completed state, got ${wireData.state}`);
      assert(wireData.chunks.length === 3, `expected 3 chunks, got ${wireData.chunks.length}`);
      assert(
        wireData.chunks.map((c) => `${c.seq}:${c.event}:${String(c.data)}`).join('|') ===
          '1:token:Hello|2:token: |3:token:world',
        `unexpected wire chunks: ${JSON.stringify(wireData.chunks)}`
      );

      // SDK getJobStream replay with afterSeq: 1
      const snap = (await d.must('getJobStream', {
        queue,
        jobId,
        afterSeq: 1,
      })) as {
        chunks: StreamChunkView[];
        closed: boolean;
        state?: string;
        truncated?: boolean;
      };
      assert(snap.closed === true, 'SDK getJobStream must report closed=true');
      assert(snap.state === 'completed', `SDK getJobStream state mismatch: ${snap.state}`);
      assert(snap.truncated === false, 'SDK getJobStream truncated must be false');
      assert(
        snap.chunks.map((c) => `${c.seq}:${String(c.data)}`).join('|') === '2: |3:world',
        `SDK getJobStream replay mismatch: ${JSON.stringify(snap.chunks)}`
      );

      // SDK live/replay SubscribeJobStream iterator with afterSeq: 1
      const sub = (await d.must('streamJob', {
        queue,
        jobId,
        afterSeq: 1,
      })) as { events: StreamEventView[] };
      assert(
        Array.isArray(sub.events) && sub.events.length === 3,
        `SDK streamJob expected 3 events (2 chunks + done), got ${JSON.stringify(sub.events)}`
      );
      assert(
        sub.events[0]?.type === 'chunk' && sub.events[0]?.seq === 2 && sub.events[0]?.data === ' ',
        `SDK streamJob event[0] mismatch: ${JSON.stringify(sub.events[0])}`
      );
      assert(
        sub.events[1]?.type === 'chunk' &&
          sub.events[1]?.seq === 3 &&
          sub.events[1]?.data === 'world',
        `SDK streamJob event[1] mismatch: ${JSON.stringify(sub.events[1])}`
      );
      assert(
        sub.events[2]?.type === 'done' && sub.events[2]?.state === 'completed',
        `SDK streamJob done event mismatch: ${JSON.stringify(sub.events[2])}`
      );

      // Post-completion StreamChunk must be rejected (Wire.call throws when ok !== true)
      let lateRejected = false;
      try {
        await w.call({ cmd: 'StreamChunk', id: jobId, data: 'late', event: 'token' });
      } catch {
        lateRejected = true;
      }
      assert(lateRejected, 'StreamChunk on completed job must fail');
    },
  },
];
