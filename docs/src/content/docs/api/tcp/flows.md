---
title: 'TCP Flow Dependency Commands'
description: 'bunqueue TCP flow dependency commands used by FlowProducer: parking active parents, legacy parent linking, child failure inspection, and dependency cleanup.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/api/tcp/flows.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">api reference · tcp · flows</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Parents and children, <em>linked.</em></h1>
  <p class="bq-hero-sub">The parent/child dependency commands behind FlowProducer: parking active parents for dynamically spawned children, reading child failures, updating links, and pruning dependencies.</p>
</div>

Part of the [TCP protocol reference](/api/tcp/). Atomic flow graph admission lives under [`PUSHF`](/api/tcp/jobs/#pushf), and reading completed child return values lives under [`GetChildrenValues`](/api/tcp/queries/#getchildrenvalues).

## Command Quick Reference

| Command | Key Fields | Response | Notes |
| --- | --- | --- | --- |
| [`MoveToWaitingChildren`](#movetowaitingchildren) | `id`, `token?` | `{ "ok": true, "data": { "moved": true } }` | Parks an `active` job in `waiting-children` until all children complete |
| [`UpdateParent`](#updateparent) | `childId`, `parentId` | `{ "ok": true }` | Compatibility command for legacy multi-request flow creation |
| [`GetFailedChildrenValues`](#getfailedchildrenvalues) | `id` | `{ "ok": true, "values": { ... } }` | Map of failed child IDs/keys to failure reasons |
| [`GetIgnoredChildrenFailures`](#getignoredchildrenfailures) | `id` | `{ "ok": true, "values": { ... } }` | Map of ignored child failures (`ignoreDependencyOnFailure`) |
| [`RemoveChildDependency`](#removechilddependency) | `id` | `{ "ok": true, "removed": bool }` | Detaches a child from its parent dependency list |
| [`RemoveUnprocessedChildren`](#removeunprocessedchildren) | `id` | `{ "ok": true }` | Removes any still-unprocessed child jobs of a parent |

## Flow Dependency Commands

### MoveToWaitingChildren

Transition an `active` job into `waiting-children`, releasing its active worker slot and lock while persisting the parked state. If the job holds a lock, `token` must match the current lease. Used when a parent dynamically spawns child jobs mid-execution and suspends until they finish.

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cmd` | `"MoveToWaitingChildren"` | Yes | Command name |
| `id` | `string` | Yes | Active parent job ID |
| `token` | `string` | If leased | Current lock token |

```json
{ "cmd": "MoveToWaitingChildren", "id": "parent-1", "token": "tok-1" }
```

```json
{ "ok": true, "data": { "moved": true } }
```

### UpdateParent

Link a child job to a parent job for legacy multi-request flow clients (new SDKs use atomic [`PUSHF`](/api/tcp/jobs/#pushf)).

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cmd` | `"UpdateParent"` | Yes | Command name |
| `childId` | `string` | Yes | Child job ID |
| `parentId` | `string` | Yes | Parent job ID |

If `parentId` already declares `childId`, only the child's parent reference updates (the parent may be active or terminal and its topology is not rewritten; queued, active, completed, DLQ, or `removeOnComplete`-tombstoned children are accepted). A newly declared edge requires a queued parent; self-links, conflicting ownership, and undeclared missing nodes fail.

```json
{ "cmd": "UpdateParent", "childId": "child-1", "parentId": "parent-1" }
```

```json
{ "ok": true }
```

### GetFailedChildrenValues

Return the recorded failure messages for children of parent `id` that failed under failure-tracking policies (such as `continueParentOnFailure` or `failParentOnFailure`).

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cmd` | `"GetFailedChildrenValues"` | Yes | Command name |
| `id` | `string` | Yes | Parent job ID |

```json
{ "cmd": "GetFailedChildrenValues", "id": "parent-1" }
```

```json
{ "ok": true, "values": { "payments:child-2": "Card declined" } }
```

### GetIgnoredChildrenFailures

Return failures recorded for children configured with `ignoreDependencyOnFailure: true`, letting the parent inspect partial errors after resuming.

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cmd` | `"GetIgnoredChildrenFailures"` | Yes | Command name |
| `id` | `string` | Yes | Parent job ID |

```json
{ "cmd": "GetIgnoredChildrenFailures", "id": "parent-1" }
```

```json
{ "ok": true, "values": { "analytics:child-3": "Upstream 503" } }
```

### RemoveChildDependency

Detach child job `id` from its parent's dependency set so the parent can proceed without waiting on that child. Returns `removed: false` if the job had no parent link.

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cmd` | `"RemoveChildDependency"` | Yes | Command name |
| `id` | `string` | Yes | Child job ID to unlink |

```json
{ "cmd": "RemoveChildDependency", "id": "child-2" }
```

```json
{ "ok": true, "removed": true }
```

### RemoveUnprocessedChildren

Cancel and remove all children of parent `id` that have not yet started processing (useful when aborting a parent flow early).

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cmd` | `"RemoveUnprocessedChildren"` | Yes | Command name |
| `id` | `string` | Yes | Parent job ID |

```json
{ "cmd": "RemoveUnprocessedChildren", "id": "parent-1" }
```

```json
{ "ok": true }
```
