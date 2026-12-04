import type { K8sClusterEngine } from './engine';

export interface K8sScenario {
  readonly id: string;
  readonly label: string;
  readonly summary: string;
  readonly run: (engine: K8sClusterEngine) => void;
}

export const K8S_SCENARIOS: readonly K8sScenario[] = [
  {
    id: 'steady',
    label: 'Active-Active HA',
    summary: '4 stateless pods balanced behind Service/bunqueue with steady load.',
    run: (engine) => {
      engine.setConfig({
        desiredReplicas: 4,
        produceRate: 110,
        workerSlots: 36,
        chaosMode: false,
        failRatePct: 2,
      });
      engine.enqueueBurst(80);
    },
  },
  {
    id: 'rolling',
    label: 'Rolling Update',
    summary: 'Zero-downtime config rollout (maxUnavailable: 0) respecting PDB minAvailable: 2.',
    run: (engine) => {
      engine.setConfig({ desiredReplicas: 4, produceRate: 130, chaosMode: false });
      engine.enqueueBurst(120);
      engine.triggerRollingUpdate();
    },
  },
  {
    id: 'sigkill',
    label: 'Pod SIGKILL',
    summary:
      'Kill a live pod holding leases; surviving RecoverySweeper reclaims and fences stale tokens.',
    run: (engine) => {
      engine.setConfig({ desiredReplicas: 4, produceRate: 140, chaosMode: false });
      engine.enqueueBurst(150);
      engine.advanceSteps(2, 50);
      const pod = [...engine.snapshot().pods]
        .filter((p) => p.ready)
        .sort((a, b) => b.ownedLeases - a.ownedLeases)[0];
      if (pod) engine.killPod(pod.id);
    },
  },
  {
    id: 'partition',
    label: 'Split-Brain Fencing',
    summary:
      'Partition a broker from PostgreSQL; late ACKs from the isolated pod are fenced (0 dupes).',
    run: (engine) => {
      engine.setConfig({ desiredReplicas: 4, produceRate: 140, chaosMode: false });
      engine.enqueueBurst(120);
      engine.advanceSteps(2, 50);
      const pod = [...engine.snapshot().pods]
        .filter((p) => p.ready)
        .sort((a, b) => b.ownedLeases - a.ownedLeases)[0];
      if (pod) engine.partitionPod(pod.id);
    },
  },
  {
    id: 'pg-restart',
    label: 'PostgreSQL Restart',
    summary:
      'Restart postgres-0: all pods flip /ready 503 and auto-heal via connectionTimeout: 5s.',
    run: (engine) => {
      engine.setConfig({ desiredReplicas: 4, produceRate: 120, chaosMode: false });
      engine.restartPostgres();
    },
  },
  {
    id: 'chaos',
    label: 'Chaos Storm',
    summary:
      'Continuous kills, drains, network partitions, bursts, and DB restarts with 0 lost jobs.',
    run: (engine) => {
      engine.setConfig({
        desiredReplicas: 4,
        produceRate: 180,
        workerSlots: 48,
        autoScaleWorkers: true,
        chaosMode: true,
      });
      engine.enqueueBurst(300);
    },
  },
];
