/** Shared terminal meter bars for the browser `bunqueue top` simulator. */

export function HeatMeter({ ratio }: { readonly ratio: number }) {
  const clamped = Math.max(0, Math.min(1, Number.isFinite(ratio) ? ratio : 0));
  const filled = Math.round(clamped * 10);
  return (
    <span className="tt-meter" aria-hidden="true">
      {Array.from({ length: 10 }, (_, idx) => {
        const cls =
          idx >= filled ? 'tt-dim' : idx >= 7 ? 'tt-red' : idx >= 4 ? 'tt-yellow' : 'tt-green';
        return (
          <span key={idx} className={cls}>
            {idx < filled ? '█' : '░'}
          </span>
        );
      })}
    </span>
  );
}

export function StackedMixBar({
  waiting,
  active,
  delayed,
  dlq,
}: {
  readonly waiting: number;
  readonly active: number;
  readonly delayed: number;
  readonly dlq: number;
}) {
  const total = waiting + active + delayed + dlq;
  if (total <= 0) return <span className="tt-dim">{'░'.repeat(20)}</span>;
  const segs = [
    { value: waiting, cls: 'tt-cyan' },
    { value: active, cls: 'tt-green' },
    { value: delayed, cls: 'tt-yellow' },
    { value: dlq, cls: 'tt-red' },
  ].filter((s) => s.value > 0);
  let remaining = 20;
  return (
    <span className="tt-meter" aria-hidden="true">
      {segs.map((seg, i) => {
        const len =
          i === segs.length - 1
            ? remaining
            : Math.min(remaining, Math.max(1, Math.round((seg.value / total) * 20)));
        remaining -= len;
        return len > 0 ? (
          <span key={seg.cls} className={seg.cls}>
            {'█'.repeat(len)}
          </span>
        ) : null;
      })}
    </span>
  );
}
