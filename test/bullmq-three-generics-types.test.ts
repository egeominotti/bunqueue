/**
 * BullMQ Parity Block 4:
 * Compile-time and runtime verification of 3-generic signatures `<T, R, N>` on
 * `Job`, `Queue`, `Worker`, `Processor`, `FlowProducer`, `JobNode`, `Bunqueue`,
 * `QueueEventMap`, `WorkerEventMap`, and `JobPro`, preserving full backward compatibility.
 */
import { describe, expect, expectTypeOf, test } from 'bun:test';
import {
  Bunqueue,
  type DlqEntry,
  type FlowJob,
  FlowProducer,
  type FlowStep,
  Job,
  type JobNode,
  type JobPro,
  type JobQueueMethods,
  type JobTemplate,
  type ManualJob,
  type Processor,
  Queue,
  type QueueEventMap,
  QueueGroup,
  Worker,
  type WorkerEventMap,
} from '../src/client';

type EmailData = { to: string };
type EmailResult = { messageId: string };
type EmailName = 'welcome' | 'reset';

describe('BullMQ 3-generic TypeScript signatures (<T, R, N>)', () => {
  test('0-, 1-, 2-, and 3-generic forms compile and preserve covariance', () => {
    // 0-generic defaults
    expectTypeOf<Job>().toEqualTypeOf<Job<unknown, unknown, string>>();
    expectTypeOf<Queue>().toEqualTypeOf<Queue<unknown, unknown, string>>();
    expectTypeOf<Worker>().toEqualTypeOf<Worker<unknown, unknown, string>>();

    // 3-generic concrete types
    type TypedJob = Job<EmailData, EmailResult, EmailName>;
    expectTypeOf<TypedJob['name']>().toEqualTypeOf<EmailName>();
    expectTypeOf<TypedJob['data']>().toEqualTypeOf<EmailData>();
    expectTypeOf<TypedJob['returnvalue']>().toEqualTypeOf<EmailResult | undefined>();
    expectTypeOf<ReturnType<TypedJob['waitUntilFinished']>>().toEqualTypeOf<Promise<EmailResult>>();
    expectTypeOf<ReturnType<TypedJob['toJSON']>['name']>().toEqualTypeOf<EmailName>();

    // JobPro alias mirrors all 3 generics
    expectTypeOf<JobPro<EmailData, EmailResult, EmailName>>().toEqualTypeOf<TypedJob>();

    // Covariance: 3-generic Job assignable to 1-generic Job<EmailData>
    expectTypeOf<TypedJob>().toMatchTypeOf<Job<EmailData>>();

    // Covariance: Worker<EmailData, EmailResult> assignable to Worker<EmailData>
    expectTypeOf<Worker<EmailData, EmailResult>>().toMatchTypeOf<Worker<EmailData>>();
    expectTypeOf<Worker<unknown, EmailResult>>().toMatchTypeOf<Worker>();

    // Event maps carry all 3 generics cleanly
    expectTypeOf<
      Parameters<QueueEventMap<EmailData, EmailResult, EmailName>['waiting']>[0]
    >().toEqualTypeOf<TypedJob>();
    expectTypeOf<
      Parameters<WorkerEventMap<EmailData, EmailResult, EmailName>['completed']>[1]
    >().toEqualTypeOf<EmailResult>();
    expectTypeOf<
      Parameters<WorkerEventMap<EmailData, EmailResult, EmailName>['active']>[0]['name']
    >().toEqualTypeOf<EmailName>();

    // Processor 3-generic
    const proc: Processor<EmailData, EmailResult, EmailName> = async (job) => {
      expectTypeOf(job.name).toEqualTypeOf<EmailName>();
      expectTypeOf(job.data.to).toEqualTypeOf<string>();
      return { messageId: `${job.name}:${job.data.to}` };
    };
    expect(typeof proc).toBe('function');

    // JobNode, FlowJob, FlowStep, DlqEntry, JobTemplate, ManualJob, ConstructorParameters, QueueGroup
    type TypedNode = JobNode<EmailData, EmailResult, EmailName>;
    expectTypeOf<TypedNode['job']>().toEqualTypeOf<TypedJob>();
    expectTypeOf<FlowJob<EmailData, EmailName>['name']>().toEqualTypeOf<EmailName>();
    expectTypeOf<FlowStep<EmailData, EmailName>['name']>().toEqualTypeOf<EmailName>();
    expectTypeOf<DlqEntry<EmailData, EmailResult, EmailName>['job']>().toEqualTypeOf<TypedJob>();
    expectTypeOf<JobTemplate<EmailData, EmailName>['name']>().toEqualTypeOf<
      EmailName | undefined
    >();
    expectTypeOf<ManualJob<EmailData, EmailName>['name']>().toEqualTypeOf<EmailName>();
    expectTypeOf<ConstructorParameters<typeof Worker<EmailData, EmailResult>>[1]>().toEqualTypeOf<
      Processor<EmailData, EmailResult, string>
    >();

    // Bunqueue, QueueGroup, JobQueueMethods & FlowProducer references compile cleanly
    const checkFns = (
      _q: Queue<EmailData, EmailResult, EmailName>,
      _w: Worker<EmailData, EmailResult, EmailName>,
      _b: Bunqueue<EmailData, EmailResult, EmailName>,
      _g: QueueGroup,
      _m: JobQueueMethods,
      _f: FlowProducer
    ) => true;
    expect(typeof checkFns).toBe('function');
  });
});
