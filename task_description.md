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

## Implementation Guide

### Code Architecture

The plugin is split across three main files:

**common.go** - Constraint processing and pod matching:
- `filterTopologySpreadConstraints()` - Converts API constraints to internal format
- `buildDefaultConstraints()` - Creates default constraints from workload selectors
- `nodeLabelsMatchSpreadConstraints()` - Checks if node has all topology keys
- `countPodsMatchSelector()` - Counts pods matching a selector in a namespace
- `mergeLabelSetWithSelector()` - Merges MatchLabelKeys into selector
- `matchNodeInclusionPolicies()` - Applies NodeAffinity/NodeTaints policies
- `podLabelsMatchSpreadConstraints()` - Checks if pod matches any constraint

**filtering.go** - State management and filtering logic:
- `calPreFilterState()` - Builds initial state by counting pods across topology domains
- `getPreFilterState()` - Retrieves state from cycle state
- `PreFilter()` - Entry point that builds state and stores it
- `Filter()` - Evaluates if a node satisfies constraints (skew calculation)
- `minMatchNum()` - Returns global minimum considering MinDomains
- `Clone()` - Deep copies state for preemption scenarios
- `criticalPaths.update()` - Maintains 2 critical paths per constraint
- `updateWithPod()` - Updates state when pod is added/removed
- `AddPod()` / `RemovePod()` - PreFilter extension points
- `sizeHeuristic()` - Estimates map size for optimization

**plugin.go** - Plugin lifecycle and constraint extraction:
- `getConstraints()` - Extracts constraints from pod spec or uses defaults
- `isSchedulableAfterNodeChange()` - Queueing hint for node updates
- `isSchedulableAfterPodChange()` - Queueing hint for pod updates
- `involvedInTopologySpreading()` - Checks if pods share namespace/node
- `hasConstraintWithNodeTaintsPolicyHonor()` - Checks if any constraint honors taints
- `checkTopologyKeyLabelsChanged()` - Detects topology label changes

### Implementation Priority

**Phase 1: Basic Constraint Processing (common.go)**
1. `filterTopologySpreadConstraints()` - Parse and filter constraints
2. `nodeLabelsMatchSpreadConstraints()` - Validate topology keys exist
3. `countPodsMatchSelector()` - Count matching pods
4. `mergeLabelSetWithSelector()` - Merge MatchLabelKeys
5. `matchNodeInclusionPolicies()` - Apply inclusion policies
6. `buildDefaultConstraints()` - Build default constraints
7. `podLabelsMatchSpreadConstraints()` - Check pod label matching

**Phase 2: State Building (filtering.go)**
8. `criticalPaths.update()` - Maintain critical paths
9. `minMatchNum()` - Calculate minimum with MinDomains
10. `calPreFilterState()` - Build complete state
11. `getPreFilterState()` - Retrieve state from cycle
12. `Clone()` - Deep copy state

**Phase 3: Filtering Logic (filtering.go)**
13. `PreFilter()` - Store initial state
14. `Filter()` - Calculate skew and reject/accept
15. `sizeHeuristic()` - Map size estimation
16. `updateWithPod()` - Update state incrementally
17. `AddPod()` / `RemovePod()` - Extension points

**Phase 4: Plugin Helpers (plugin.go)**
18. `getConstraints()` - Extract pod constraints
19. `involvedInTopologySpreading()` - Check pod involvement
20. `hasConstraintWithNodeTaintsPolicyHonor()` - Check taints policy
21. `isSchedulableAfterNodeChange()` - Node change hints
22. `isSchedulableAfterPodChange()` - Pod change hints
23. `checkTopologyKeyLabelsChanged()` - Detect label changes

## Key Functions

### calPreFilterState(ctx, pod, allNodes) (*preFilterState, error)

**Purpose:** Build the initial state by counting how many pods matching each constraint's selector exist in each topology domain.

**Algorithm:**
1. Get constraints using `getConstraints(pod)`
2. If no constraints, return empty state
3. Initialize state with:
   - `Constraints`: array of constraints
   - `CriticalPaths`: array of criticalPaths (one per constraint)
   - `TpValueToMatchNum`: array of maps (topology value → count)
4. For each constraint:
   - Create empty map for topology value counts
   - Create criticalPaths initialized with MaxInt32
5. Process all nodes in parallel using `parallelizer`:
   - Skip nodes without all required topology keys
   - Skip nodes not matching inclusion policies
   - For each pod on the node:
     - Skip if pod has DeletionTimestamp != nil
     - Skip if namespace differs from incoming pod
     - If selector matches pod labels:
       - Increment count for node's topology value
       - Update critical paths
6. Return populated state

**Key Points:**
- Use `nodeLabelsMatchSpreadConstraints()` to validate nodes
- Use `countPodsMatchSelector()` to count matching pods per node
- Apply `matchNodeInclusionPolicies()` when feature enabled
- Must handle empty selectors (count = 0)

### Filter(ctx, cycleState, pod, nodeInfo) *fwk.Status

**Purpose:** Evaluate if placing the pod on this node would violate topology spread constraints.

**Algorithm:**
1. Get preFilterState using `getPreFilterState(cycleState)`
2. If state is nil or empty, return nil (allow)
3. Get node from nodeInfo
4. For each constraint in state:
   - Check if node has topology key label, if not return UnschedulableAndUnresolvable
   - Get topology value from node labels
   - Get matchNum from `TpValueToMatchNum[constraint][topologyValue]`
   - Calculate selfMatchNum (1 if pod matches selector, 0 otherwise)
   - Get minMatchNum using `state.minMatchNum(constraintID, constraint.MinDomains)`
   - Calculate skew: `matchNum + selfMatchNum - minMatchNum`
   - If skew > constraint.MaxSkew, return Unschedulable
5. Return nil (node accepted)

**Return Values:**
- `nil` - Node satisfies all constraints
- `Unschedulable` - Skew exceeds MaxSkew
- `UnschedulableAndUnresolvable` - Missing topology key

### criticalPaths.update(topologyValue, count)

**Purpose:** Maintain exactly 2 critical paths: the minimum count and a second path (not necessarily second minimum).

**Algorithm:**
1. Check if topologyValue exists in paths[0] or paths[1]
2. If exists at index i:
   - Update paths[i].MatchNum = count
   - If paths[0].MatchNum > paths[1].MatchNum, swap them
3. If doesn't exist:
   - If count < paths[0].MatchNum:
     - Move paths[0] to paths[1]
     - Set paths[0] = {topologyValue, count}
   - Else if count < paths[1].MatchNum:
     - Set paths[1] = {topologyValue, count}

**Why 2 paths:** Optimization for preemption where we only need to track minimum and a backup value.

### minMatchNum(constraintID, minDomains) (int, error)

**Purpose:** Calculate the global minimum pod count, adjusted for MinDomains requirement.

**Algorithm:**
1. Get the first critical path (guaranteed minimum)
2. Count number of topology domains: `len(TpValueToMatchNum[constraintID])`
3. If domain count < minDomains, return 0
4. Otherwise return `CriticalPaths[constraintID][0].MatchNum`

**Rationale:** When there aren't enough topology domains, treat global minimum as 0 to allow spreading to start.

### getPreFilterState(cycleState) (*preFilterState, error)

**Purpose:** Retrieve the preFilterState from cycleState with proper error handling.

**Algorithm:**
1. Read from cycleState using key `preFilterStateKey`
2. If error, return formatted error
3. Type assert to `*preFilterState`
4. If assertion fails, return type conversion error
5. Return state

### updateWithPod(state, updatedPod, preemptorPod, node, delta)

**Purpose:** Incrementally update state when a pod is added (delta=+1) or removed (delta=-1).

**Algorithm:**
1. Validate: return if state is nil, namespaces differ, or node is nil
2. Check if node has all required topology keys
3. Get node affinity requirement from preemptorPod
4. If legacy mode (feature disabled), check node affinity and return if not matched
5. For each constraint:
   - Check if updatedPod matches constraint selector
   - If feature enabled, check if node matches inclusion policies
   - Get topology value from node labels
   - Update count: `TpValueToMatchNum[i][topologyValue] += delta`
   - Update critical paths with new count

### Clone() fwk.StateData

**Purpose:** Create a deep copy of state for preemption scenarios where each node evaluation needs isolated state.

**Algorithm:**
1. If state is nil, return nil
2. Create new state with:
   - Shared Constraints (immutable)
   - New CriticalPaths array (copy each element)
   - New TpValueToMatchNum array (clone each map)
3. Return copied state

## Data Structures

### preFilterState

**Purpose:** Cache computed pod distribution across topology domains to avoid recalculation during filtering.

**Fields:**
- `Constraints []topologySpreadConstraint` - Parsed constraints (shared, not copied)
- `CriticalPaths []*criticalPaths` - Min and second-min paths per constraint
- `TpValueToMatchNum []map[string]int` - Maps topology value → pod count per constraint

**Lifecycle:**
1. Built in `PreFilter()` phase by `calPreFilterState()`
2. Stored in cycleState
3. Retrieved in `Filter()` via `getPreFilterState()`
4. Updated incrementally via `AddPod()`/`RemovePod()` during preemption
5. Cloned when evaluating preemption on different nodes

### criticalPaths

**Purpose:** Optimization to track only 2 paths instead of all topology values.

**Structure:** Array of 2 elements:
- `[0]` - Always holds minimum pod count across all topology values
- `[1]` - Holds a count >= minimum (not necessarily second-minimum)

**Why not track all paths:** Memory optimization. For preemption we only need to know minimum to calculate skew.

**Invariant:** `paths[0].MatchNum <= paths[1].MatchNum`

### topologySpreadConstraint

**Purpose:** Internal representation of API constraint with parsed selector.

**Fields:**
- `MaxSkew int32` - Maximum allowed imbalance
- `TopologyKey string` - Node label key defining topology domain
- `Selector labels.Selector` - Parsed label selector (not pointer)
- `MinDomains int32` - Minimum domains required (default 1)
- `NodeAffinityPolicy v1.NodeInclusionPolicy` - How to handle node affinity (default Honor)
- `NodeTaintsPolicy v1.NodeInclusionPolicy` - How to handle node taints (default Ignore)

**Conversion:** Created from `v1.TopologySpreadConstraint` by `filterTopologySpreadConstraints()`.

## Implementation Tips

### Step 1: Start with Common Helpers

Implement these first as they have no dependencies:
- `nodeLabelsMatchSpreadConstraints()` - Simple loop checking all keys exist
- `countPodsMatchSelector()` - Loop through pods, check namespace, deletion, and selector
- `podLabelsMatchSpreadConstraints()` - Check if any constraint's selector matches

### Step 2: Implement Constraint Processing

These build on step 1:
- `mergeLabelSetWithSelector()` - Create selector from labels, add requirements
- `matchNodeInclusionPolicies()` - Check NodeAffinityPolicy and NodeTaintsPolicy
- `filterTopologySpreadConstraints()` - Parse selectors, set defaults, filter by action
- `buildDefaultConstraints()` - Use helper.DefaultSelector() to get workload selector

### Step 3: Build State Management

Core state building:
- `criticalPaths.update()` - Handle 3 cases: update existing, new minimum, new second path
- `minMatchNum()` - Check domain count vs MinDomains, return 0 or paths[0].MatchNum
- `getPreFilterState()` - Read from cycleState with error handling
- `Clone()` - Deep copy CriticalPaths and TpValueToMatchNum

### Step 4: Implement PreFilter State Building

Main state computation:
- `calPreFilterState()` - Use parallelizer to process nodes, build maps and critical paths
  - Use `nodeLabelsMatchSpreadConstraints()` early to skip invalid nodes
  - Process each constraint's selector against all pods
  - Update counts and critical paths as you go

### Step 5: Implement Filtering

Core filtering logic:
- `PreFilter()` - Call `calPreFilterState()`, handle empty constraints (return Skip), write to cycleState
- `Filter()` - Get state, check topology key exists, calculate skew, compare to MaxSkew
  - Return UnschedulableAndUnresolvable for missing keys
  - Return Unschedulable when skew > MaxSkew

### Step 6: Implement Dynamic Updates

Preemption support:
- `updateWithPod()` - Check namespace, node labels, apply legacy/new inclusion logic, update counts and paths
- `AddPod()` - Get state, call updateWithPod with delta=+1
- `RemovePod()` - Get state, call updateWithPod with delta=-1

### Step 7: Implement Plugin Helpers

Plugin lifecycle:
- `getConstraints()` - Check pod.Spec.TopologySpreadConstraints, else use buildDefaultConstraints
- `involvedInTopologySpreading()` - Check UID equality or same namespace + scheduled
- `hasConstraintWithNodeTaintsPolicyHonor()` - Loop constraints checking NodeTaintsPolicy
- `isSchedulableAfterNodeChange()` - Get constraints, check if node has topology keys or labels changed
- `isSchedulableAfterPodChange()` - Get constraints, check label changes, toleration changes
- `checkTopologyKeyLabelsChanged()` - Compare old/new node labels for constraint topology keys

## Common Pitfalls

### Empty Selector Handling
- Empty selectors match **zero pods**, not all pods
- `selector.Empty()` returns true for empty selectors
- Always check and return 0 in `countPodsMatchSelector()`

### DeletionTimestamp Check
- Pods with `DeletionTimestamp != nil` are terminating
- These pods must be **excluded** from counting
- Check this in `countPodsMatchSelector()` and `calPreFilterState()`

### Node Inclusion Policies
- Legacy behavior: only apply NodeAffinity filtering
- New behavior: apply both NodeAffinity and NodeTaints based on policy
- Check `enableNodeInclusionPolicyInPodTopologySpread` feature flag
- When disabled, still apply NodeAffinity but ignore NodeTaintsPolicy

### Critical Paths Maintenance
- paths[0] is **always minimum**, but paths[1] is **not always second-minimum**
- paths[1] just needs to be >= paths[0]
- After updating a path, always check if paths[0] > paths[1] and swap
- When inserting new minimum, move old paths[0] to paths[1]

### MinDomains Handling
- Default MinDomains to 1 when nil in API constraint
- When domain count < MinDomains, minMatchNum should be **0**
- This allows pods to spread to new domains even if empty

### Skew Calculation Order
- Formula: `skew = matchNum + selfMatchNum - minMatchNum`
- selfMatchNum is 1 if **incoming pod** matches selector, 0 otherwise
- Don't confuse with counting existing pods (matchNum)
- Reject when skew **> MaxSkew** (not >=)

### PreFilter Skip Condition
- Return `fwk.Skip` when constraints array is **empty after filtering**
- This happens when pod has no DoNotSchedule constraints
- Don't skip when state is nil (that's an error)

### Namespace Filtering
- All pod counting and matching must be **same namespace** as incoming pod
- Check `pod.Namespace == incomingPod.Namespace`
- Apply in `countPodsMatchSelector()` and `updateWithPod()`

### MatchLabelKeys Feature
- Only merge when `enableMatchLabelKeysInPodTopologySpread` is true
- Extract label **values** from incoming pod for keys in MatchLabelKeys
- Add these as additional label requirements to selector
- Skip keys that don't exist in pod labels

### Topology Key Missing
- If node doesn't have topology key label, return **UnschedulableAndUnresolvable**
- Not just Unschedulable - the node will never be able to satisfy this constraint
- This is different from skew violation which could resolve with pod changes
