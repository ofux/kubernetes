# Pod Preemption in Kubernetes Scheduler

## Brief Overview

When a high-priority pod cannot be scheduled due to insufficient resources, the scheduler identifies lower-priority victim pods to evict, enabling the high-priority pod to run. The system evaluates multiple nodes, selecting victims that minimize disruption while respecting Pod Disruption Budgets (PDBs).

## Implementation Location

The preemption logic spans two main packages:
- `pkg/scheduler/framework/preemption` - Core preemption evaluation framework
- `pkg/scheduler/framework/plugins/defaultpreemption` - Default preemption plugin implementation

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
1. **Remove phase**: Remove all pods with priority < preemptor priority from the node
2. **Fit test**: Test if preemptor fits on the resulting node; if not, node is unsuitable
3. **Reprieve phase**: Add pods back one by one in order of importance (descending); the victim set consists of pods that cannot be added back

**Pod importance ordering** (most to least important):
- Primary: Pod priority (higher is more important)
- Secondary: Runtime duration (longer running is more important)

**PDB violation handling**: When determining which pods to add back in the reprieve phase, reprieve PDB-violating victims before non-violating victims to minimize the number of PDB violations.

### PDB Violation Detection

For each victim pod, check if it matches any PDB selector (PDB must be in same namespace as pod). When a match is found:
- Skip pods that are already in the PDB's `DisruptedPods` map
- Decrement the PDB's `DisruptionsAllowed` counter
- If the counter becomes negative, mark this as a PDB violation

### Candidate Discovery

Process for finding candidate nodes:
1. **Filter**: Exclude nodes with `Unschedulable` status from consideration
2. **Shortlist**: Select a subset of nodes to evaluate using formula: `min(max(percentage * total_nodes, absolute_min), total_nodes)`
3. **Random offset**: Start evaluation at a random offset in the node list (for load balancing)
4. **Parallel evaluation**: Run dry-run victim selection on each shortlisted node in parallel
5. **Collection**: Atomically collect results into two lists: non-violating candidates and violating candidates
6. **Early termination**: Stop searching once enough non-violating candidates are found

### Candidate Selection

Given multiple candidate nodes, select the best one using these **sequential tie-breaking criteria** (evaluate in order, stop when a unique winner is found):

1. **Fewest PDB violations**: Prefer nodes where fewer PDB violations occur
2. **Lowest highest-priority victim**: Among victims on the node, prefer the node with the lowest maximum priority
3. **Lowest sum of victim priorities**: Sum all victim priorities (offset each by MaxInt32+1 to handle negative priorities correctly)
4. **Fewest victims**: Prefer nodes requiring fewer pods to be evicted
5. **Most recent earliest start time**: Among all victims, compare the earliest start time; prefer the node where that earliest start time is most recent
6. **Alphabetically first node name**: Final tie-breaker

Note: Custom scoring functions can replace the default tie-breaking logic.

### Victim Eviction

**Eviction methods by pod state:**
- Waiting pods (not yet running): Reject via the Permit plugin
- Running pods: Add `DisruptionTarget` condition to pod status, then delete the pod

**Synchronous mode**: Evict all victims in parallel (wait for all to complete)

**Asynchronous mode** (when enabled):
- Mark the preemptor pod as "running preemption" in the framework (blocks the pod from being re-queued)
- Launch a background goroutine that evicts all victims except the last one in parallel
- After those evictions complete, unmark the preemptor before evicting the last victim
- This allows the scheduler to continue processing other pods while preemption is in progress

### Nominated Pod Clearing

After selecting a node for preemption, clear the `NominatedNodeName` field from all pods that:
- Are currently nominated to the selected node
- Have priority lower than the preemptor pod's priority

This ensures lower-priority pods don't reserve the node after the high-priority pod has claimed it.

### Extender Integration

External scheduler extenders can participate in the preemption decision:
1. Convert the candidate list to a map format: `node_name → list_of_victim_pods`
2. Process each configured extender sequentially (in order)
3. Each extender can filter or modify the victim list for each node
4. If an extender returns an error that is ignorable, or returns an empty victim set, skip that extender and continue
5. The final filtered candidate list is used for the final selection
