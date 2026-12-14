import { expect, test } from 'bun:test';

import { Connection } from '../src/connection.js';
import { commitFlow, validateFlowSnapshots } from '../src/flow-commit.js';
import { planChain } from '../src/flow-plan-legacy.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

test('flow commit sends the complete plan with exactly one PUSHF command', async () => {
  const brokerPort = await getSharedBrokerPort();
  const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
  const connection = new Connection({ host: '127.0.0.1', port: proxy.port });
  const queueName = uniqueQueue('flow-commit');
  const idPrefix = uniqueQueue('commit');
  let index = 0;
  const jobs = planChain(
    [
      { name: 'first', queueName },
      { name: 'second', queueName },
    ],
    () => `${idPrefix}-${index++}`
  ).jobs;

  try {
    expect((await commitFlow(connection, jobs)).size).toBe(2);
    expect(proxy.commands).toHaveLength(1);
    expect(proxy.commands[0]?.payload).toMatchObject({ cmd: 'PUSHF', jobs });
  } finally {
    connection.close();
    await proxy.close();
  }
});

test('flow commit skips transport for an empty plan', async () => {
  const brokerPort = await getSharedBrokerPort();
  const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
  const connection = new Connection({ host: '127.0.0.1', port: proxy.port });
  try {
    expect((await commitFlow(connection, [])).size).toBe(0);
    expect(proxy.commands).toHaveLength(0);
    expect(connection.isConnected).toBe(false);
  } finally {
    connection.close();
    await proxy.close();
  }
});

test('flow snapshot validation rejects malformed, duplicate and wrong-queue entries', () => {
  const jobs = [
    { id: 'one', queue: 'queue-a', input: { data: { name: 'one' } } },
    { id: 'two', queue: 'queue-b', input: { data: { name: 'two' } } },
  ];
  const valid = [
    { id: 'two', queue: 'queue-b', state: 'waiting' },
    { id: 'one', queue: 'queue-a', state: 'waiting' },
  ];
  expect([...validateFlowSnapshots(jobs, valid).keys()]).toEqual(['two', 'one']);
  for (const snapshots of [
    undefined,
    {},
    [valid[0]],
    [valid[0], null],
    [valid[0], valid[0]],
    [valid[0], { ...valid[1], id: 'foreign' }],
    [valid[0], { id: 'foreign' }],
    [valid[0], { ...valid[1], queue: 'wrong' }],
    [valid[0], { ...valid[1], id: 42 }],
    [valid[0], { id: 42 }],
    [valid[0], 42],
  ]) {
    expect(() => validateFlowSnapshots(jobs, snapshots)).toThrow(/Invalid PUSHF response/);
  }
});

test('flow commit reports a missing response envelope through snapshot validation', async () => {
  const brokerPort = await getSharedBrokerPort();
  const proxy = await startRealTcpProxy({
    upstreamPort: brokerPort,
    onRequest: (cmd) => (cmd === 'PUSHF' ? { reply: { ok: true } } : 'forward'),
  });
  const connection = new Connection({ host: '127.0.0.1', port: proxy.port });
  const jobs = [
    { id: uniqueQueue('one'), queue: uniqueQueue('q'), input: { data: { name: 'one' } } },
  ];
  try {
    // Bun's assertion types return void, but awaiting rejects keeps failures in this test.
    await expect(commitFlow(connection, jobs)).rejects.toThrow(
      'Invalid PUSHF response: committed job snapshots are missing'
    );
  } finally {
    connection.close();
    await proxy.close();
  }
});
