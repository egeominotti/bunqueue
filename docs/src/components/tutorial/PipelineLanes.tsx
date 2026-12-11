import type { TutorialJobState, TutorialJobView } from '../../lib/tutorial/types';

interface PipelineLanesProps {
  jobs: TutorialJobView[];
}

const LANES: ReadonlyArray<{ state: TutorialJobState; label: string }> = [
  { state: 'waiting', label: 'Waiting' },
  { state: 'delayed', label: 'Delayed' },
  { state: 'active', label: 'Active' },
  { state: 'completed', label: 'Completed' },
  { state: 'dlq', label: 'DLQ' },
];

function formatPreview(value: unknown): string {
  let raw: string;
  if (typeof value === 'string') {
    raw = value;
  } else {
    try {
      raw = JSON.stringify(value);
    } catch {
      raw = String(value);
    }
  }
  return raw.length > 52 ? `${raw.slice(0, 49)}...` : raw;
}

export default function PipelineLanes({ jobs }: PipelineLanesProps) {
  if (jobs.length === 0) {
    return (
      <div className="bqt-empty-state">
        No queue jobs recorded yet. Run your code to watch jobs flow across all five lifecycle
        lanes.
      </div>
    );
  }

  const grouped: Record<TutorialJobState, TutorialJobView[]> = {
    waiting: [],
    delayed: [],
    active: [],
    completed: [],
    dlq: [],
  };
  for (const job of jobs) grouped[job.state].push(job);

  return (
    <div className="bqt-lanes-scroll">
      <div className="bqt-lanes">
        {LANES.map(({ state, label }) => {
          const laneJobs = grouped[state];
          return (
            <section
              key={state}
              className={`bqt-lane bqt-lane--${state}`}
              aria-label={`${label} jobs`}
            >
              <header className="bqt-lane-head">
                <span className="bqt-lane-dot" aria-hidden="true" />
                <h3 className="bqt-lane-title">{label}</h3>
                <span className="bqt-lane-count">{laneJobs.length}</span>
              </header>
              <ul className="bqt-lane-list">
                {laneJobs.length === 0 ? (
                  <li className="bqt-lane-empty">Empty</li>
                ) : (
                  laneJobs.map((job) => {
                    const isRetry = job.state === 'delayed' && job.attemptsMade > 0;
                    const showAttempts = job.maxAttempts > 1 || job.attemptsMade > 0;
                    const showProgress = job.state === 'active' || job.progress > 0;
                    const hasMeta =
                      Boolean(job.groupId) ||
                      job.tags.length > 0 ||
                      job.weight > 1 ||
                      (job.state === 'delayed' && Boolean(job.delay));

                    return (
                      <li
                        key={`${job.queue}:${job.id}`}
                        className={`bqt-job ${isRetry ? 'bqt-job--retry' : ''}`}
                      >
                        <div className="bqt-job-top">
                          <span className="bqt-job-id">#{job.id}</span>
                          <span className="bqt-job-badges">
                            {job.priority > 0 && (
                              <span className="bqt-pill bqt-pill--prio">P{job.priority}</span>
                            )}
                            {showAttempts && (
                              <span className="bqt-pill bqt-pill--attempt">
                                {job.attemptsMade}/{job.maxAttempts}
                              </span>
                            )}
                          </span>
                        </div>
                        <div className="bqt-job-name" title={job.name}>
                          {job.name}
                        </div>
                        <div className="bqt-job-sub">
                          <span>{job.queue}</span>
                          {job.processedBy && <span>by {job.processedBy}</span>}
                        </div>
                        {hasMeta && (
                          <div className="bqt-job-tags">
                            {job.groupId && (
                              <span className="bqt-pill bqt-pill--group">group:{job.groupId}</span>
                            )}
                            {job.weight > 1 && (
                              <span className="bqt-pill bqt-pill--weight">w:{job.weight}</span>
                            )}
                            {job.state === 'delayed' && job.delay && (
                              <span className="bqt-pill bqt-pill--delay">{job.delay}ms</span>
                            )}
                            {job.tags.map((tag) => (
                              <span key={tag} className="bqt-pill bqt-pill--tag">
                                {tag}
                              </span>
                            ))}
                          </div>
                        )}
                        {showProgress && (
                          <div className="bqt-job-prog-wrap">
                            <span
                              className="bqt-job-prog"
                              role="progressbar"
                              aria-valuenow={job.progress}
                              aria-valuemin={0}
                              aria-valuemax={100}
                            >
                              <i style={{ width: `${job.progress}%` }} />
                            </span>
                            <span className="bqt-job-prog-num">{job.progress}%</span>
                          </div>
                        )}
                        {job.failedReason && (
                          <div className="bqt-job-err" title={job.failedReason}>
                            {job.failedReason}
                          </div>
                        )}
                        {job.result !== undefined && !job.failedReason && (
                          <div className="bqt-job-res" title={formatPreview(job.result)}>
                            =&gt; {formatPreview(job.result)}
                          </div>
                        )}
                      </li>
                    );
                  })
                )}
              </ul>
            </section>
          );
        })}
      </div>
    </div>
  );
}
