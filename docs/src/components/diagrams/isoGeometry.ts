/** Pure 2.5D isometric SVG geometry primitives shared by Operations docs diagrams. */

export interface IsoPrism {
  readonly top: string;
  readonly left: string;
  readonly right: string;
}

/** Build the top, left, and right SVG polygon point strings for an isometric box. */
export function isoBox(cx: number, topY: number, rx: number, ry: number, h: number): IsoPrism {
  return {
    top: `${cx},${topY - ry} ${cx + rx},${topY} ${cx},${topY + ry} ${cx - rx},${topY}`,
    left: `${cx - rx},${topY} ${cx},${topY + ry} ${cx},${topY + ry + h} ${cx - rx},${topY + h}`,
    right: `${cx},${topY + ry} ${cx + rx},${topY} ${cx + rx},${topY + h} ${cx},${topY + ry + h}`,
  };
}

/** Build the SVG path string for an isometric cylinder body centered at (cx, topY). */
export function isoCylinderBody(
  cx: number,
  topY: number,
  rx: number,
  ry: number,
  h: number
): string {
  const x1 = cx - rx;
  const x2 = cx + rx;
  const botY = topY + h;
  return `M ${x1} ${topY} L ${x1} ${botY} A ${rx} ${ry} 0 0 0 ${x2} ${botY} L ${x2} ${topY} Z`;
}
