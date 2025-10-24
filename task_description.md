# DaemonSet Rolling Update Controller

## Brief Overview
Manages rolling updates for DaemonSets across a Kubernetes cluster by selecting pods to delete or create based on two distinct update strategies (no-surge and surge), respecting availability and surge constraints.

## Available Dependencies
- k8s.io/api: v0.0.0 (apps/v1, core/v1)
- k8s.io/apimachinery: v0.0.0 (metav1, util/intstr)
- k8s.io/klog/v2: v2.130.1
- k8s.io/kubernetes/pkg/api/v1/pod (IsPodAvailable)
- k8s.io/kubernetes/pkg/controller/daemon/util (SurgeCount, UnavailableCount, IsPodUpdated, GetTemplateGeneration)
- k8s.io/component-helpers/scheduling/corev1 (FindMatchingUntoleratedTaint)
- k8s.io/component-helpers/scheduling/corev1/nodeaffinity (GetRequiredNodeAffinity)

## Core Requirements

### Update Strategy Selection

**No-Surge Strategy** (maxSurge=0):
- Delete old pods sequentially up to maxUnavailable limit
- Unavailable old pods always selected for deletion
- Available old pods selected for deletion until maxUnavailable reached

**Surge Strategy** (maxSurge>0):
- Create new pods before deleting old pods
- Create up to maxSurge new pods while old pods still running
- Delete old pod only after new pod becomes available on same node

### Pod Availability

Pod is available when all conditions met:
- Ready condition = True
- Ready for at least MinReadySeconds
- Not being deleted (DeletionTimestamp = nil)

### Node Scheduling Predicates

**NodeShouldRunDaemonPod** returns (shouldRun, shouldContinueRunning):
- shouldRun=true when: NodeName matches (if specified), NodeAffinity matches, tolerates NoSchedule taints, tolerates NoExecute taints
- shouldContinueRunning=true when: shouldRun=true OR (NodeAffinity/NodeName matches AND tolerates NoExecute taints, but fails NoSchedule taint check)

### Counting and Limits

**desiredNumberScheduled**: Count of nodes where NodeShouldRunDaemonPod returns shouldRun=true

**maxUnavailable**: From RollingUpdate spec (int or percentage), rounded up, applied to desiredNumberScheduled

**maxSurge**: From RollingUpdate spec (int or percentage), rounded up, applied to desiredNumberScheduled

**Default fallback**: When maxSurge=0 and maxUnavailable=0 and desiredNumberScheduled>0, use maxUnavailable=1

### No-Surge Update Flow

**Unavailability counting**:
- Count as unavailable: Unavailable new pods, nodes with both old and new pods, nodes with neither pod, nodes with excess pods (multiple old or multiple new)
- Do not count: Available new pods, old pods (available or unavailable)

**Pod selection**:
- Always select unavailable old pods for deletion
- Select available old pods for deletion until (numUnavailable + selected) = maxUnavailable
- Skip nodes with excess pods (let manage loop handle)

### Surge Update Flow

**Surge counting** (numSurge):
- Count as surging: Unavailable new pods on nodes with old pods, nodes with excess pods

**Availability counting** (numAvailable):
- Count available old pods across all nodes (including sunsetted nodes)
- Count available new pods on nodes without old pods

**Pod creation**:
- Always create new pods on nodes with unavailable old pods (where NodeShouldRunDaemonPod=true)
- Create new pods on nodes with available old pods until numSurge = maxSurge

**Pod deletion**:
- Delete old pod when new pod on same node becomes available
- Delete old pod immediately on sunsetted node (NodeShouldRunDaemonPod=false) if pod unavailable
- Delete old pod on sunsetted node (NodeShouldRunDaemonPod=false) if pod available AND numAvailable > desiredNumberScheduled

### Pod Identification

**Updated pod**: Hash label matches current template hash OR (for backward compatibility) generation label matches template generation

**Excess pods**: Node has multiple old pods OR multiple new pods

**Deleted pods**: DeletionTimestamp != nil (ignored in all counting and selection)

### Edge Conditions

**Sunsetted nodes** (NodeShouldRunDaemonPod returns shouldRun=false):
- With maxSurge=0: Delete unavailable old pods immediately; delete available old pods respecting maxUnavailable
- With maxSurge>0: Keep old pod until new pod available elsewhere OR old pod unavailable OR excess availability exists

**Nodes with both old and new pods**:
- No-Surge: Count as unavailable (let manage loop clean up)
- Surge: Count new pod as surging if unavailable; delete old pod when new pod available

**Nodes with neither pod**:
- No-Surge: Count as unavailable (manage loop will create)
- Surge: Do nothing (manage loop will create)
