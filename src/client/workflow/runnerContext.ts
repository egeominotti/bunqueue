/** Step lookup and execution context construction helpers for the workflow runner. */

import { isIterationOf } from './identity';
import type { Execution, StepContext, StepDefinition } from './types';
import type { Workflow } from './workflow';

/** Find a step definition by name across all node types */
export function findStepDef(wf: Workflow, name: string): StepDefinition | null {
  for (const node of wf.nodes) {
    if (node.type === 'step' && node.def.name === name) return node.def;
    if (node.type === 'branch') {
      for (const steps of node.def.paths.values()) {
        const found = steps.find((s) => s.name === name);
        if (found) return found;
      }
    }
    if (node.type === 'parallel') {
      const found = node.def.steps.find((s) => s.name === name);
      if (found) return found;
    }
    if (node.type === 'doUntil' || node.type === 'doWhile') {
      const found = node.def.steps.find((s) => s.name === name);
      if (found) return found;
    }
    if (node.type === 'forEach') {
      if (node.def.step.name === name) return node.def.step;
    }
  }
  // Only now consider iteration records. Two passes, not one: a loop body named
  // `charge` and a separate step named `charge:extra` both "start with charge:", so a
  // single prefix pass resolved `charge:extra` to the LOOP's definition. Its own
  // rollback never ran and the loop's ran twice. Exact names win outright, and an
  // iteration suffix must be numeric — the only suffix this engine generates.
  for (const node of wf.nodes) {
    if (node.type === 'doUntil' || node.type === 'doWhile') {
      const found = node.def.steps.find((s) => isIterationOf(name, s.name));
      if (found) return found;
    }
    if (node.type === 'forEach' && isIterationOf(name, node.def.step.name)) {
      return node.def.step;
    }
  }
  return null;
}

/** Build a StepContext from the current execution state */
export function buildContext(exec: Execution): StepContext {
  const stepResults: Record<string, unknown> = {};
  for (const [name, record] of Object.entries(exec.steps)) {
    if (record.status === 'completed') stepResults[name] = record.result;
  }
  return {
    input: exec.input,
    steps: stepResults,
    signals: exec.signals,
    executionId: exec.id,
  };
}
