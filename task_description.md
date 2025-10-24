# Pod Preemption in Kubernetes Scheduler

## Brief Overview

When a high-priority pod cannot be scheduled due to insufficient resources, the scheduler identifies lower-priority victim pods to evict, enabling the high-priority pod to run. The system evaluates multiple nodes, selecting victims that minimize disruption while respecting Pod Disruption Budgets (PDBs).

## Available Dependencies

- k8s.io/api (core/v1, policy/v1)
- k8s.io/apimachinery
- k8s.io/client-go
- k8s.io/component-helpers/scheduling/corev1
- k8s.io/klog/v2
- k8s.io/kube-scheduler/extender/v1
- k8s.io/kube-scheduler/framework
- golang.org/x/sync

## Core Requirements

### Preemption Eligibility

Reject if:
- PreemptionPolicy is `Never`
- Nominated node has pods terminating due to preemption (wait for completion)

Re-evaluate if nominated node status is `UnschedulableAndUnresolvable`.

### Victim Selection

Three-phase algorithm per node:
1. Remove all pods with priority < preemptor priority
2. Test if preemptor fits; if not, node unsuitable
3. Add pods back by importance (descending); victim set = pods that cannot be added back

Pod importance (descending): Priority, then runtime duration.

PDB violations: Reprieve PDB-violating victims before non-violating victims to minimize violations.

### PDB Violation Detection

Match pod against PDB selectors (same namespace). Decrement PDB's `DisruptionsAllowed`; if negative, mark violation. Skip pods in PDB's `DisruptedPods` map.

### Candidate Discovery

1. Filter nodes with `Unschedulable` status
2. Shortlist subset using `max(percentage * total, absolute_min, total_nodes)`
3. Random offset starting point
4. Parallel dry-run victim selection per node
5. Atomic collection into non-violating and violating candidate lists
6. Early termination when sufficient non-violating candidates collected

### Candidate Selection

Sequential tie-breaking criteria (stop when unique winner):
1. Fewest PDB violations
2. Lowest highest-priority victim
3. Lowest sum of victim priorities (offset by MaxInt32+1 to handle negatives)
4. Fewest victims
5. Most recent earliest victim start time
6. First alphabetically

Custom scoring functions can replace defaults.

### Victim Eviction

Waiting pods: Reject via Permit plugin.
Running pods: Add `DisruptionTarget` condition, then delete.

Synchronous: Evict all victims in parallel.

Asynchronous:
- Mark preemptor as "running preemption" (blocks re-queuing)
- Background goroutine evicts all but last victim in parallel
- Unmark before evicting last victim

### Nominated Pod Clearing

Clear `NominatedNodeName` from all pods nominated to selected node with priority < preemptor priority.

### Extender Integration

Convert candidates to map (node → victims). Process each extender sequentially; extenders filter/modify victims. Ignorable extender errors or empty victim sets skip that extender.
