/** Top-level frame composer for `bunqueue top`. */

import { createPalette, padRight } from './ansi';
import { renderInspectPane, renderJobInspectPane, renderSplitPreview } from './renderDetails';
import { renderFooter, renderHeader, renderTabBar } from './renderHeader';
import { renderNodesPane } from './renderNodes';
import { renderActivityPane, renderDlqPane, renderHelpPane } from './renderOverlays';
import {
  renderCronsPane,
  renderQueuesPane,
  renderWebhooksPane,
  renderWorkersPane,
} from './renderViews';
import { renderWorkflowInspectPane, renderWorkflowsPane } from './renderWorkflows';
import type { TopState } from './types';

const MIN_COLS = 60;
const MIN_ROWS = 14;
const SPLIT_MIN_ROWS = 26;

/** Render one full terminal frame fitted strictly within `cols x rows`. */
export function renderFrame(state: TopState, cols: number, rows: number, color: boolean): string {
  const width = Math.max(1, Number.isFinite(cols) ? Math.floor(cols) : MIN_COLS);
  const height = Math.max(1, Number.isFinite(rows) ? Math.floor(rows) : MIN_ROWS);
  const p = createPalette(color, state.theme);

  if (width < MIN_COLS || height < MIN_ROWS) {
    const notice = [
      `${p.brand}${p.bold}bunqueue top${p.reset}`,
      `${p.yellow}Resize terminal to >= ${MIN_COLS}x${MIN_ROWS}${p.reset}`,
      `${p.dim}Current: ${width}x${height} · q quit${p.reset}`,
    ];
    return notice
      .slice(0, height)
      .map((line) => padRight(line, width))
      .join('\n');
  }

  const headerLines = renderHeader(state, width, color, p);
  const tabLine = renderTabBar(state, width, p);
  const footerLine = renderFooter(state, width, p);

  const wantSplit =
    state.showSplit &&
    height >= SPLIT_MIN_ROWS &&
    !state.showHelp &&
    !state.inspectQueue &&
    !state.inspectJobId &&
    !state.inspectWorkflowId &&
    state.view === 'queues';
  const splitLines = wantSplit ? renderSplitPreview(state, width, p) : [];

  const bodyHeight = Math.max(5, height - headerLines.length - splitLines.length - 2);
  let bodyLines: string[];
  if (state.showHelp) {
    bodyLines = renderHelpPane(width, bodyHeight, p);
  } else if (state.inspectJobId) {
    bodyLines = renderJobInspectPane(state, width, bodyHeight, p);
  } else if (state.inspectWorkflowId) {
    bodyLines = renderWorkflowInspectPane(state, width, bodyHeight, p);
  } else if (state.inspectQueue) {
    bodyLines = renderInspectPane(state, width, bodyHeight, p);
  } else if (state.view === 'workers') {
    bodyLines = renderWorkersPane(state, width, bodyHeight, p);
  } else if (state.view === 'crons') {
    bodyLines = renderCronsPane(state, width, bodyHeight, p);
  } else if (state.view === 'dlq') {
    bodyLines = renderDlqPane(state, width, bodyHeight, p);
  } else if (state.view === 'webhooks') {
    bodyLines = renderWebhooksPane(state, width, bodyHeight, p);
  } else if (state.view === 'activity') {
    bodyLines = renderActivityPane(state, width, bodyHeight, p);
  } else if (state.view === 'workflows') {
    bodyLines = renderWorkflowsPane(state, width, bodyHeight, p);
  } else if (state.view === 'nodes') {
    bodyLines = renderNodesPane(state, width, bodyHeight, p);
  } else {
    bodyLines = renderQueuesPane(state, width, bodyHeight, color, p);
  }

  return [...headerLines, tabLine, ...bodyLines, ...splitLines, footerLine]
    .slice(0, height)
    .map((line) => padRight(line, width))
    .join('\n');
}

/** Wrap a rendered frame with cursor-home and per-line clear for flicker-free TTY redraws. */
export function toInteractiveFrame(frame: string): string {
  const lines = frame.split('\n').map((line) => `${line}\x1b[K`);
  return `\x1b[H${lines.join('\r\n')}\x1b[J`;
}
