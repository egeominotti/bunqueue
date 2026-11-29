/**
 * Pure 30-degree isometric 3D projection helpers for architectural SVG blueprints.
 * Axes: +x -> down-right, +y -> down-left, +z -> straight up.
 */

export interface IsoConfig {
  ox: number;
  oy: number;
  unit: number;
}

export type Vec3 = readonly [number, number, number];

export interface IsoBoxFaces {
  top: string;
  left: string;
  right: string;
  ridge: string;
  topCenter: readonly [number, number];
  frontBottom: readonly [number, number];
  backTop: readonly [number, number];
}

export interface IsoWireframe {
  top: string;
  bottom: string;
  pillars: string[];
}

const COS30 = 0.8660254;
const SIN30 = 0.5;
const r = (n: number): number => Math.round(n * 10) / 10;

export function project(cfg: IsoConfig, x: number, y: number, z = 0): readonly [number, number] {
  if (
    !Number.isFinite(cfg.ox) ||
    !Number.isFinite(cfg.oy) ||
    !Number.isFinite(cfg.unit) ||
    cfg.unit <= 0 ||
    !Number.isFinite(x) ||
    !Number.isFinite(y) ||
    !Number.isFinite(z)
  ) {
    throw new RangeError(
      `Invalid isometric projection input: cfg=(${cfg.ox}, ${cfg.oy}, ${cfg.unit}), pt=(${x}, ${y}, ${z})`
    );
  }
  const px = cfg.ox + (x - y) * COS30 * cfg.unit;
  const py = cfg.oy + (x + y) * SIN30 * cfg.unit - z * cfg.unit;
  return [r(px), r(py)];
}

export function pts(points: ReadonlyArray<readonly [number, number]>): string {
  return points.map(([x, y]) => `${x},${y}`).join(' ');
}

export function isoPath(cfg: IsoConfig, coords: ReadonlyArray<Vec3>): string {
  return coords
    .map(([x, y, z], i) => {
      const [px, py] = project(cfg, x, y, z);
      return `${i === 0 ? 'M' : 'L'}${px} ${py}`;
    })
    .join(' ');
}

/** Compute the three visible faces and specular front ridge of an axis-aligned 3D prism. */
export function isoBox(
  cfg: IsoConfig,
  x: number,
  y: number,
  z: number,
  dx: number,
  dy: number,
  dz: number
): IsoBoxFaces {
  if (
    !Number.isFinite(dx) ||
    !Number.isFinite(dy) ||
    !Number.isFinite(dz) ||
    dx < 0 ||
    dy < 0 ||
    dz < 0
  ) {
    throw new RangeError(
      `isoBox dimensions must be finite and non-negative: (${dx}, ${dy}, ${dz})`
    );
  }
  const tBack = project(cfg, x, y, z + dz);
  const tRight = project(cfg, x + dx, y, z + dz);
  const tFront = project(cfg, x + dx, y + dy, z + dz);
  const tLeft = project(cfg, x, y + dy, z + dz);

  const bRight = project(cfg, x + dx, y, z);
  const bFront = project(cfg, x + dx, y + dy, z);
  const bLeft = project(cfg, x, y + dy, z);

  return {
    top: pts([tBack, tRight, tFront, tLeft]),
    left: pts([tLeft, tFront, bFront, bLeft]),
    right: pts([tRight, tFront, bFront, bRight]),
    ridge: `M${tLeft[0]} ${tLeft[1]} L${tFront[0]} ${tFront[1]} L${tRight[0]} ${tRight[1]}`,
    topCenter: project(cfg, x + dx / 2, y + dy / 2, z + dz),
    frontBottom: bFront,
    backTop: tBack,
  };
}

/** Compute a flat diamond polygon at height z (for drop shadows, deck plates, and zones). */
export function isoPlate(
  cfg: IsoConfig,
  x: number,
  y: number,
  z: number,
  dx: number,
  dy: number
): string {
  return pts([
    project(cfg, x, y, z),
    project(cfg, x + dx, y, z),
    project(cfg, x + dx, y + dy, z),
    project(cfg, x, y + dy, z),
  ]);
}

/** Compute a translucent wireframe enclosure (dashed CAD process/cluster boundary). */
export function isoWireBox(
  cfg: IsoConfig,
  x: number,
  y: number,
  z: number,
  dx: number,
  dy: number,
  dz: number
): IsoWireframe {
  return {
    top: isoPlate(cfg, x, y, z + dz, dx, dy),
    bottom: isoPlate(cfg, x, y, z, dx, dy),
    pillars: [
      isoPath(cfg, [
        [x, y, z],
        [x, y, z + dz],
      ]),
      isoPath(cfg, [
        [x + dx, y, z],
        [x + dx, y, z + dz],
      ]),
      isoPath(cfg, [
        [x, y + dy, z],
        [x, y + dy, z + dz],
      ]),
      isoPath(cfg, [
        [x + dx, y + dy, z],
        [x + dx, y + dy, z + dz],
      ]),
    ],
  };
}

/** Compute subtle isometric floor grid lines over [x0..x1] x [y0..y1] at height z. */
export function isoGrid(
  cfg: IsoConfig,
  x0: number,
  x1: number,
  y0: number,
  y1: number,
  step = 1,
  z = 0
): string[] {
  if (
    !Number.isFinite(x0) ||
    !Number.isFinite(x1) ||
    !Number.isFinite(y0) ||
    !Number.isFinite(y1) ||
    !Number.isFinite(step) ||
    !Number.isFinite(z) ||
    step <= 0 ||
    x1 < x0 ||
    y1 < y0 ||
    (x1 - x0) / step > 500 ||
    (y1 - y0) / step > 500
  ) {
    throw new RangeError(
      `Invalid isoGrid bounds or step: x=[${x0},${x1}], y=[${y0},${y1}], step=${step}`
    );
  }
  const lines: string[] = [];
  for (let x = x0; x <= x1 + 1e-6; x += step) {
    lines.push(
      isoPath(cfg, [
        [x, y0, z],
        [x, y1, z],
      ])
    );
  }
  for (let y = y0; y <= y1 + 1e-6; y += step) {
    lines.push(
      isoPath(cfg, [
        [x0, y, z],
        [x1, y, z],
      ])
    );
  }
  return lines;
}

/** Project a short glowing LED status bar across a prism's left or right vertical face. */
export function isoFaceBar(
  cfg: IsoConfig,
  face: 'left' | 'right',
  x: number,
  y: number,
  z: number,
  len: number,
  thickness = 0.14
): string {
  if (face === 'left') {
    return pts([
      project(cfg, x, y, z + thickness),
      project(cfg, x + len, y, z + thickness),
      project(cfg, x + len, y, z),
      project(cfg, x, y, z),
    ]);
  }
  return pts([
    project(cfg, x, y, z + thickness),
    project(cfg, x, y + len, z + thickness),
    project(cfg, x, y + len, z),
    project(cfg, x, y, z),
  ]);
}
