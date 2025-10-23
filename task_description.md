# Pod Topology Spread Constraint Evaluator

## Brief Overview

A Kubernetes scheduler plugin that evaluates pod placement to spread pods evenly across topology domains (zones, nodes, etc.) based on configurable constraints. Prevents unbalanced pod distribution by calculating skew and rejecting node placements that exceed maximum allowed imbalance.

## Available Dependencies

- k8s.io/api: v0.0.0 (local staging)
- k8s.io/apimachinery: v0.0.0 (local staging)
- k8s.io/component-helpers: v0.0.0 (local staging)
- k8s.io/kube-scheduler: v0.0.0 (local staging)
- k8s.io/klog/v2: v2.130.1

## Core Requirements

### Constraint Matching

**Pod Selection:**
- Match pods by namespace (must match incoming pod's namespace)
- Apply label selector to filter matching pods
- Exclude pods with non-nil DeletionTimestamp
- Empty selector matches zero pods

**Constraint Sources:**
- Use pod's TopologySpreadConstraints when specified
- Fall back to default constraints when pod has none
- Filter constraints by WhenUnsatisfiable action (DoNotSchedule)
- Default MinDomains to 1 when nil
- Default NodeAffinityPolicy to Honor when nil
- Default NodeTaintsPolicy to Ignore when nil

**MatchLabelKeys Support:**
- When enabled, merge MatchLabelKeys from pod's labels into selector
- Extract label values from incoming pod for keys in MatchLabelKeys
- Combine extracted labels with existing selector

### Node Filtering

**Topology Key Requirements:**
- Reject nodes missing the topology key label
- Reject with UnschedulableAndUnresolvable when topology key absent

**Node Inclusion Policies:**
- When NodeAffinityPolicy is Honor: exclude nodes that don't match pod's NodeAffinity
- When NodeTaintsPolicy is Honor: exclude nodes with untolerated NoSchedule taints
- When NodeInclusionPolicy feature disabled: only apply NodeAffinity filtering (legacy behavior)

### Skew Calculation

**Formula:**
```
skew = matchNum + selfMatchNum - minMatchNum
```

Where:
- `matchNum`: existing pod count in node's topology value
- `selfMatchNum`: 1 if incoming pod matches constraint's selector, 0 otherwise
- `minMatchNum`: global minimum pod count across all topology values

**MinDomains Adjustment:**
- When number of topology domains < MinDomains: set minMatchNum to 0
- When number of topology domains >= MinDomains: use actual minimum pod count

**Constraint Violation:**
- Reject node when skew > MaxSkew
- Return Unschedulable status

### PreFilter Phase

**State Building:**
- Build state tracking pod counts per topology value for each constraint
- Process all nodes in parallel to count matching pods
- Group pod counts by topology key values
- Track critical paths: topology values with minimum and second-minimum pod counts

**Critical Paths Optimization:**
- Store exactly 2 critical paths per constraint
- First path holds topology value with minimum pod count
- Second path holds topology value with pod count >= minimum (not necessarily second-minimum)
- Update paths incrementally when pod counts change

**Node Consideration:**
- Skip nodes without all required topology keys
- Apply node inclusion policies before counting pods

### Dynamic State Updates

**AddPod:**
- Increment pod count for affected topology value
- Update critical paths for the topology value
- Skip if pod's namespace differs from incoming pod
- Skip if node lacks constraint's topology key
- Skip if node doesn't match inclusion policies

**RemovePod:**
- Decrement pod count for affected topology value
- Update critical paths for the topology value
- Same filtering rules as AddPod

### Edge Cases

**Missing Constraints:**
- Return Skip status when pod has zero constraints after filtering
- Allow all nodes when preFilterState is empty

**Empty Selector:**
- Count zero matching pods for empty selectors
- Still track topology values but with zero counts

**Default Constraints with No Matching Selector:**
- When using default constraints, derive selector from Services, ReplicationControllers, ReplicaSets, StatefulSets
- Return empty constraints if no matching workload selector found
