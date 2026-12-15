/** SQLite persistence for BullMQ v6.7.14 native Relay state (schema v41). */

import type {
  PersistedRelayNode,
  PersistedRelaySubscription,
  RelayPersistenceAdapter,
  RelayPersistenceSnapshot,
  RelayPublishPersistenceBatch,
} from '../../../domain/types/relay';
import { SqliteRelayStore } from './relayStore';
import { SqliteTelemetry } from './telemetry';

export abstract class SqliteRelay extends SqliteTelemetry implements RelayPersistenceAdapter {
  private relayStoreInstance: SqliteRelayStore | null = null;

  private get relayStore(): SqliteRelayStore {
    return (this.relayStoreInstance ??= new SqliteRelayStore(this.db));
  }

  registerRelayNodeTx(node: PersistedRelayNode): void {
    this.safeWrite(() => {
      this.relayStore.registerNodeTx(node);
    });
  }

  updateRelayNodeHeartbeat(
    namespace: string,
    nodeId: string,
    lastHeartbeat: number,
    leaseUntil: number
  ): void {
    this.safeWrite(() => {
      this.relayStore.updateHeartbeat(namespace, nodeId, lastHeartbeat, leaseUntil);
    });
  }

  deleteRelayNode(namespace: string, nodeId: string): void {
    this.safeWrite(() => {
      this.relayStore.deleteNodeTx(namespace, nodeId);
    });
  }

  sweepRelayNamespace(namespace: string, expiredNodeIds: readonly string[], now: number): void {
    this.safeWrite(() => {
      this.relayStore.sweepNamespaceTx(namespace, expiredNodeIds, now);
    });
  }

  saveRelaySubscription(sub: PersistedRelaySubscription): void {
    this.safeWrite(() => {
      this.relayStore.saveSubscription(sub);
    });
  }

  deleteRelaySubscription(
    namespace: string,
    nodeId: string,
    endpointId: string,
    pattern?: string
  ): void {
    this.safeWrite(() => {
      this.relayStore.deleteSubscription(namespace, nodeId, endpointId, pattern);
    });
  }

  deleteRelayRetained(namespace: string, topic: string): void {
    this.safeWrite(() => {
      this.relayStore.deleteRetained(namespace, topic);
    });
  }

  persistRelayPublish(batch: RelayPublishPersistenceBatch): void {
    this.safeWrite(() => {
      this.relayStore.persistPublishTx(batch);
    });
  }

  ackRelayInbox(namespace: string, nodeId: string, upToSeq: number): void {
    this.safeWrite(() => {
      this.relayStore.ackInbox(namespace, nodeId, upToSeq);
    });
  }

  loadRelaySnapshot(): RelayPersistenceSnapshot {
    return this.relayStore.loadSnapshot();
  }
}
