/** Shared types and CSS token helpers for data-driven 2.5D isometric docs diagrams. */

export type IsoTone = 'pink' | 'teal' | 'indigo' | 'amber' | 'rose' | 'neutral';
export type IsoShape = 'box' | 'cylinder';

export interface IsoNode {
  readonly badge?: string;
  readonly label: string;
  readonly sub?: string;
  readonly tone: IsoTone;
  readonly shape?: IsoShape;
}

export interface IsoPipelineScene {
  readonly kind: 'pipeline';
  readonly steps: readonly IsoNode[];
  readonly edges?: readonly string[];
  readonly returnArc?: { readonly label: string; readonly tone?: IsoTone };
  readonly footer?: string;
}

export interface IsoHubScene {
  readonly kind: 'hub';
  readonly left: readonly IsoNode[];
  readonly center: IsoNode;
  readonly right: readonly IsoNode[];
  readonly leftEdge?: string;
  readonly rightEdge?: string;
  readonly footer?: string;
}

export interface IsoCompareSide {
  readonly badge: string;
  readonly tone: IsoTone;
  readonly left: IsoNode;
  readonly right: IsoNode;
  readonly headline: string;
  readonly detail: string;
  readonly takeaway: string;
}

export interface IsoCompareScene {
  readonly kind: 'compare';
  readonly optionA: IsoCompareSide;
  readonly optionB: IsoCompareSide;
}

export interface IsoDagScene {
  readonly kind: 'dag';
  readonly root: IsoNode;
  readonly branches: readonly IsoNode[];
  readonly sink: IsoNode;
  readonly leftEdge?: string;
  readonly rightEdge?: string;
  readonly footer?: string;
}

export type IsoScene = IsoPipelineScene | IsoHubScene | IsoCompareScene | IsoDagScene;

export interface DocIsoSpec {
  readonly eyebrow: string;
  readonly title: string;
  readonly caption: string;
  readonly scene: IsoScene;
}

export function toneColor(tone: IsoTone): string {
  switch (tone) {
    case 'teal':
      return 'var(--bqd-tone-emerald)';
    case 'pink':
      return 'var(--bqd-tone-pink)';
    case 'indigo':
      return 'var(--bqd-tone-indigo)';
    case 'amber':
      return 'var(--bqd-tone-amber)';
    case 'rose':
      return 'var(--bqd-tone-rose)';
    case 'neutral':
      return 'var(--bqd-muted)';
  }
}
