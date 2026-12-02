export type DiagramTone = 'neutral' | 'pink' | 'emerald' | 'indigo' | 'amber' | 'rose';

export interface StateNodeGeometry {
  id: string;
  label: string;
  sub?: string;
  x: number;
  y: number;
  w?: number;
  h?: number;
  tone?: DiagramTone;
}

export interface StateEdgeGeometry {
  from: string;
  to: string;
  label?: string;
  dashed?: boolean;
  tone?: DiagramTone;
  curve?: number;
}

export interface ComputedStateEdge {
  d: string;
  labelX: number;
  labelY: number;
  labelW: number;
  label?: string;
  dashed: boolean;
  tone: DiagramTone;
  fromLabel: string;
  toLabel: string;
}

const DEFAULT_W = 136;
const DEFAULT_H = 52;

function clipToBox(
  cx: number,
  cy: number,
  hw: number,
  hh: number,
  tx: number,
  ty: number,
  pad: number
): { x: number; y: number } {
  const dx = tx - cx;
  const dy = ty - cy;
  if (dx === 0 && dy === 0) return { x: cx, y: cy - hh - pad };
  const scale = 1 / Math.max(Math.abs(dx) / (hw + pad), Math.abs(dy) / (hh + pad));
  return {
    x: Number((cx + dx * scale).toFixed(1)),
    y: Number((cy + dy * scale).toFixed(1)),
  };
}

export function resolveStateEdges(
  nodes: StateNodeGeometry[],
  edges: StateEdgeGeometry[]
): ComputedStateEdge[] {
  const byId = new Map(nodes.map((node) => [node.id, node]));
  const result: ComputedStateEdge[] = [];

  for (const edge of edges) {
    const src = byId.get(edge.from);
    const dst = byId.get(edge.to);
    if (!src || !dst) {
      throw new Error(
        `StateDiagram edge references unknown node "${!src ? edge.from : edge.to}" (${edge.from} -> ${edge.to})`
      );
    }

    const hw1 = (src.w ?? DEFAULT_W) / 2;
    const hh1 = (src.h ?? DEFAULT_H) / 2;
    const hw2 = (dst.w ?? DEFAULT_W) / 2;
    const hh2 = (dst.h ?? DEFAULT_H) / 2;
    const tone: DiagramTone = edge.tone ?? 'neutral';
    const labelW = edge.label ? Math.max(48, Math.ceil(edge.label.length * 7.8 + 18)) : 0;

    if (src.id === dst.id) {
      const lift = edge.curve ?? -42;
      const side = lift <= 0 ? -1 : 1;
      const sx = Number((src.x - hw1 * 0.34).toFixed(1));
      const ex = Number((src.x + hw1 * 0.34).toFixed(1));
      const sy = Number((src.y + side * (hh1 + 2)).toFixed(1));
      const ey = Number((src.y + side * (hh1 + 4)).toFixed(1));
      const cy = Number((src.y + side * (hh1 + Math.abs(lift) + 12)).toFixed(1));
      result.push({
        d: `M ${sx} ${sy} Q ${src.x} ${cy} ${ex} ${ey}`,
        labelX: src.x,
        labelY: Number((0.25 * sy + 0.5 * cy + 0.25 * ey).toFixed(1)),
        labelW,
        label: edge.label,
        dashed: Boolean(edge.dashed),
        tone,
        fromLabel: src.label,
        toLabel: dst.label,
      });
      continue;
    }

    const curve = edge.curve ?? 0;
    if (curve === 0) {
      const p1 = clipToBox(src.x, src.y, hw1, hh1, dst.x, dst.y, 2);
      const p2 = clipToBox(dst.x, dst.y, hw2, hh2, src.x, src.y, 4);
      result.push({
        d: `M ${p1.x} ${p1.y} L ${p2.x} ${p2.y}`,
        labelX: Number(((p1.x + p2.x) / 2).toFixed(1)),
        labelY: Number(((p1.y + p2.y) / 2).toFixed(1)),
        labelW,
        label: edge.label,
        dashed: Boolean(edge.dashed),
        tone,
        fromLabel: src.label,
        toLabel: dst.label,
      });
      continue;
    }

    const dx = dst.x - src.x;
    const dy = dst.y - src.y;
    const len = Math.hypot(dx, dy) || 1;
    const nx = -dy / len;
    const ny = dx / len;
    const cx = Number(((src.x + dst.x) / 2 + nx * curve).toFixed(1));
    const cy = Number(((src.y + dst.y) / 2 + ny * curve).toFixed(1));
    const p1 = clipToBox(src.x, src.y, hw1, hh1, cx, cy, 2);
    const p2 = clipToBox(dst.x, dst.y, hw2, hh2, cx, cy, 4);

    result.push({
      d: `M ${p1.x} ${p1.y} Q ${cx} ${cy} ${p2.x} ${p2.y}`,
      labelX: Number((0.25 * p1.x + 0.5 * cx + 0.25 * p2.x).toFixed(1)),
      labelY: Number((0.25 * p1.y + 0.5 * cy + 0.25 * p2.y).toFixed(1)),
      labelW,
      label: edge.label,
      dashed: Boolean(edge.dashed),
      tone,
      fromLabel: src.label,
      toLabel: dst.label,
    });
  }

  return result;
}
