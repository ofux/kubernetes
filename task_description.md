# Pod Topology Spread Constraint Evaluator

## Brief Overview

A Kubernetes scheduler plugin that evaluates pod placement to spread pods evenly across topology domains (zones, nodes, etc.) based on configurable constraints. Prevents unbalanced pod distribution by calculating skew and rejecting node placements that exceed maximum allowed imbalance.

## Quick Start

**Current State:** The codebase has stub implementations that compile but fail tests. Your task is to replace the stub returns with actual logic.

**Files to Implement:**
- `pkg/scheduler/framework/plugins/podtopologyspread/common.go` - 7 functions
- `pkg/scheduler/framework/plugins/podtopologyspread/filtering.go` - 11 functions
- `pkg/scheduler/framework/plugins/podtopologyspread/plugin.go` - 6 functions

**Success Criteria:** All tests pass when running `go test -v` in the plugin directory.

**Key Implementation Pattern:**
1. Find stub functions (those returning `nil`, `0`, `true`, `false` without logic)
2. Replace stub returns with actual implementation following the specs below
3. Add required imports only when you use them (see "Required Imports" section)
4. Test frequently to catch errors early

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

**LabelSelector Parsing:**
- Parse LabelSelector using `metav1.LabelSelectorAsSelector(c.LabelSelector)`
- When LabelSelector is nil, this returns an empty selector that matches nothing (labels.nothingSelector)
- Empty selectors must match **zero pods**, never all pods

**MatchLabelKeys Support:**
- When enabled, merge MatchLabelKeys from pod's labels into selector
- IMPORTANT: Only merge MatchLabelKeys if LabelSelector is non-nil. If LabelSelector is nil, keep the nothingSelector unchanged.
- Extract label values from incoming pod for keys in MatchLabelKeys
- Combine extracted labels with existing selector using mergeLabelSetWithSelector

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

### Queueing Hints

Queueing hints optimize scheduler performance by determining whether a pod should be re-queued when cluster state changes. Return values:
- `fwk.Queue` - Re-queue the pod (change may make it schedulable)
- `fwk.QueueSkip` - Don't re-queue (change is irrelevant)

**isSchedulableAfterNodeChange:**
Return `fwk.Queue` when:
1. **Node Add**: Created node matches pod's topology spread constraints
2. **Node Delete**: Deleted node matched pod's topology spread constraints
3. **Node Update**: Original and modified nodes have different matching status (one matches constraints, other doesn't)
4. **Label Update**: Modified node matches constraints AND topology key labels changed between original and modified
5. **Taint Update**: Modified node matches constraints AND taints changed between original and modified

Return `fwk.QueueSkip` for all other cases.

**isSchedulableAfterPodChange:**
First check `involvedInTopologySpreading()` - if false for both original and modified pods, return `fwk.QueueSkip`.

Return `fwk.Queue` when:
1. **Pod Modify (same UID)**: Target pod's tolerations changed AND at least one constraint has `NodeTaintsPolicy == Honor`
2. **Pod Modify (different pod)**: Labels changed such that selector matching changed for any constraint
3. **Pod Add**: Added pod's labels match any constraint's selector
4. **Pod Delete**: Deleted pod's labels match any constraint's selector

Return `fwk.QueueSkip` when:
1. Pod modify but labels unchanged
2. Pod modify but label changes don't affect selector matching
3. Pod add but labels don't match any constraint
4. Pod delete but labels don't match any constraint

**involvedInTopologySpreading:**
Return true when:
- Pod UIDs match (same pod), OR
- Incoming pod has NodeName (is scheduled) AND same namespace as podWithSpreading

Return false otherwise.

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
21. `checkTopologyKeyLabelsChanged()` - Detect label changes
22. `isSchedulableAfterNodeChange()` - Node change hints (IMPORTANT: complex logic, see Step 8)
23. `isSchedulableAfterPodChange()` - Pod change hints (IMPORTANT: complex logic, see Step 8)

**Note:** The queueing hints (isSchedulableAfterNodeChange and isSchedulableAfterPodChange) are critical for test success. They have complex conditional logic - refer to Step 8 and the Queueing Hints section for detailed implementation guidance.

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

## Critical Implementation Details

### Current State
The codebase has **stub implementations** that return placeholder values:
- All functions in `filtering.go`, `common.go`, and `plugin.go` currently return empty/default values
- The code **compiles successfully** but tests fail because implementations are missing
- You must **replace the stub returns** with actual logic

### Required Imports
When implementing functions, you will need to add these imports:
- `common.go`: Add `metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"`, `v1helper "k8s.io/component-helpers/scheduling/corev1"`, `"k8s.io/kubernetes/pkg/scheduler/framework/plugins/helper"`, `"k8s.io/utils/ptr"`
- `filtering.go`: Add `"fmt"`, `"maps"`, `"k8s.io/apimachinery/pkg/labels"`, `"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"`, `"k8s.io/klog/v2"`
- `plugin.go`: Add `"k8s.io/apimachinery/pkg/api/equality"`, `"k8s.io/apimachinery/pkg/labels"`, `"k8s.io/kubernetes/pkg/scheduler/util"`

**IMPORTANT:** Only add imports when you actually use them in your implementation. Don't add all imports at once.

### Function Return Value Patterns

**PreFilter Phase:**
- `PreFilter()` must call `calPreFilterState()`, store result in cycleState, and return `fwk.Skip` status when constraints are empty
- `calPreFilterState()` must return `&preFilterState{}` (not nil) when there are no constraints
- Store state in cycleState using: `cycleState.Write(preFilterStateKey, s)`

**State Retrieval:**
- `getPreFilterState()` must read from cycleState using key `preFilterStateKey`
- Return formatted error if cycleState.Read() fails or type assertion fails
- Error format: `fmt.Errorf("reading %q from cycleState: %w", preFilterStateKey, err)` or `fmt.Errorf("%+v convert to podtopologyspread.preFilterState error", c)`

**Clone Implementation:**
- Return nil if state is nil
- Copy `CriticalPaths` array by creating new array and copying each element: `copy.CriticalPaths[i] = &criticalPaths{paths[0], paths[1]}`
- Clone `TpValueToMatchNum` maps using `maps.Clone()` from Go standard library
- Constraints array is shared (not copied) because it's immutable

**Critical Paths Update:**
- Check if topology value exists in paths[0] or paths[1] first
- If exists, update the MatchNum and swap if paths[0] > paths[1]
- If doesn't exist, compare against both paths and update the appropriate one
- Always maintain invariant: paths[0].MatchNum <= paths[1].MatchNum

**Node Filtering:**
- `Filter()` must check topology key existence and return `fwk.UnschedulableAndUnresolvable` when missing
- Use `klog.V(5).Info()` for logging node rejections (see error messages in constants)
- Return `fwk.Unschedulable` (not `fwk.UnschedulableAndUnresolvable`) when skew exceeds MaxSkew

**Constraint Processing:**
- `filterTopologySpreadConstraints()` must parse label selector using `metav1.LabelSelectorAsSelector(c.LabelSelector)`
- When `c.LabelSelector` is nil, `metav1.LabelSelectorAsSelector()` returns an empty selector (labels.nothingSelector)
- Empty selectors match **zero pods** - this is critical for correctness
- **CRITICAL**: Do NOT merge MatchLabelKeys when `c.LabelSelector` is nil - must preserve nothingSelector behavior
- Only merge MatchLabelKeys when `c.LabelSelector` is non-nil AND feature is enabled
- Default values: MinDomains=1 (use `ptr.Deref(c.MinDomains, 1)`), NodeAffinityPolicy=Honor, NodeTaintsPolicy=Ignore
- Only process constraints where `WhenUnsatisfiable == action` parameter

**State Updates:**
- `updateWithPod()` must check namespace match, node label match, and inclusion policies before updating
- When feature disabled (legacy mode), only check NodeAffinity, not NodeTaints
- Update both `TpValueToMatchNum` and `CriticalPaths` for each affected constraint

### Helper Function Usage

**Default Constraints:**
- Use `helper.DefaultSelector(p, pl.services, pl.replicationCtrls, pl.replicaSets, pl.statefulSets)` to get workload selector
- If selector is empty, return `nil, nil` (no default constraints)

**Node Affinity:**
- Get required node affinity using `nodeaffinity.GetRequiredNodeAffinity(pod)`
- Match nodes using `requiredSchedulingTerm.Match(node)`
- Ignore parsing errors for backwards compatibility: `if match, _ := requiredSchedulingTerm.Match(node)`

**Node Taints:**
- Find untolerated taints using `v1helper.FindMatchingUntoleratedTaint(node.Spec.Taints, pod.Spec.Tolerations, helper.DoNotScheduleTaintsFilterFunc())`
- Return false from matchNodeInclusionPolicies when untolerated NoSchedule taints found

**Parallelization:**
- Use `pl.parallelizer.Until(ctx, len(allNodes), processNode, pl.Name())` to process nodes in parallel
- Define processNode as a closure that processes one node at index n

**Type Conversion for Queue Hints:**
- Use `util.As[*v1.Node](oldObj, newObj)` to convert interface{} to *v1.Node
- Use `util.As[*v1.Pod](oldObj, newObj)` to convert interface{} to *v1.Pod
- Returns (originalObj, modifiedObj, error)
- For Add events: originalObj is nil, modifiedObj is non-nil
- For Delete events: originalObj is non-nil, modifiedObj is nil
- For Update events: both are non-nil
- Always check for nil before accessing fields

## Implementation Tips

### Step 1: Start with Common Helpers

Implement these first as they have no dependencies:
- `nodeLabelsMatchSpreadConstraints()` - Simple loop checking all keys exist (replace `return true`)
- `countPodsMatchSelector()` - Loop through pods, check namespace, deletion, and selector (replace `return 0`)
- `podLabelsMatchSpreadConstraints()` - Check if any constraint's selector matches (replace `return false`)

### Step 2: Implement Constraint Processing

These build on step 1:
- `mergeLabelSetWithSelector()` - Create selector from labels using `labels.SelectorFromSet()`, then add all requirements from original selector
- `matchNodeInclusionPolicies()` - Check NodeAffinityPolicy first (return false if doesn't match), then NodeTaintsPolicy (return false if untolerated taints found)
- `filterTopologySpreadConstraints()` - Loop through constraints, filter by `WhenUnsatisfiable == action`, parse selector using `metav1.LabelSelectorAsSelector()`, handle MatchLabelKeys ONLY if LabelSelector is non-nil AND feature enabled, set defaults
- `buildDefaultConstraints()` - Call `filterTopologySpreadConstraints()` with `pl.defaultConstraints`, get selector using `helper.DefaultSelector()`, return nil if selector is empty, assign selector to all constraints

### Step 3: Build State Management

Core state building:
- `criticalPaths.update()` - First check if tpVal exists in paths[0] or paths[1] (compare strings), update MatchNum if exists and swap if needed, otherwise insert in appropriate position
- `minMatchNum()` - Get minMatchNum from `paths[0].MatchNum`, count domains with `len(TpValueToMatchNum[constraintID])`, return 0 if domain count < minDomains, else return minMatchNum
- `getPreFilterState()` - Call `cycleState.Read(preFilterStateKey)`, check error, type assert to `*preFilterState`, return formatted errors
- `Clone()` - Check if nil, create new state with shared Constraints, new slices for CriticalPaths and TpValueToMatchNum, copy each criticalPaths element, clone each map

### Step 4: Implement PreFilter State Building

Main state computation:
- `calPreFilterState()` - Get constraints, return empty state if none, initialize state with arrays, use parallelizer to process nodes in parallel
  - Create processNode closure that takes index n
  - In processNode: get node from allNodes[n], check node affinity (if feature disabled), check node has all topology keys, build array of topologyCount
  - For each constraint: check inclusion policies (if feature enabled), get topology value, count matching pods, append to topologyCount array
  - Store topologyCount array in slice indexed by node
  - After parallelizer: aggregate counts from all nodes into state.TpValueToMatchNum
  - Initialize critical paths using `newCriticalPaths()`, then update with each topology value and count

### Step 5: Implement Filtering

Core filtering logic:
- `PreFilter()` - Call `calPreFilterState()`, check error, check if empty constraints (return `fwk.Skip`), write state to cycleState, return nil
- `Filter()` - Get node from nodeInfo, get state, return nil if empty constraints, loop through constraints
  - Check if node has topology key, return `fwk.UnschedulableAndUnresolvable` with logging if missing
  - Get topology value from node labels, get matchNum from state map (defaults to 0 if not present)
  - Calculate selfMatchNum (1 if pod matches selector, 0 otherwise) using `labels.Set(pod.Labels)`
  - Get minMatchNum from state, calculate skew = matchNum + selfMatchNum - minMatchNum
  - If skew > MaxSkew, log and return `fwk.Unschedulable`
  - Return nil if all constraints pass

### Step 6: Implement Dynamic Updates

Preemption support:
- `updateWithPod()` - Check state/pod/node not nil, check namespace match, check node has all topology keys, get required node affinity
  - If feature disabled: check node affinity and return if doesn't match
  - Convert pod labels to `labels.Set`, loop through constraints
  - Check if pod matches constraint selector, skip if not
  - If feature enabled: check inclusion policies, skip if doesn't match
  - Get topology value from node labels, update count: `state.TpValueToMatchNum[i][topologyValue] += delta`
  - Update critical paths with new count
- `AddPod()` - Get state from cycleState (handle error), call `updateWithPod(s, podInfoToAdd.GetPod(), podToSchedule, nodeInfo.Node(), 1)`, return nil
- `RemovePod()` - Get state from cycleState (handle error), call `updateWithPod(s, podInfoToRemove.GetPod(), podToSchedule, nodeInfo.Node(), -1)`, return nil

### Step 7: Implement Plugin Helpers

Plugin lifecycle:
- `getConstraints()` - If pod has TopologySpreadConstraints, call filterTopologySpreadConstraints with DoNotSchedule action, else call buildDefaultConstraints
- `involvedInTopologySpreading()` - Return true if UIDs match OR if incomingPod has NodeName and same namespace as podWithSpreading
- `hasConstraintWithNodeTaintsPolicyHonor()` - Loop through constraints, return true if any has `NodeTaintsPolicy == v1.NodeInclusionPolicyHonor`
- `checkTopologyKeyLabelsChanged()` - Loop through constraints, check if `originalLabels[topologyKey] != modifiedLabels[topologyKey]`
- `sizeHeuristic()` - Return nodes if `constraint.TopologyKey == v1.LabelHostname`, else return 0

### Step 8: Implement Queueing Hints (Critical for Performance)

**isSchedulableAfterNodeChange:**
1. Use `util.As[*v1.Node](oldObj, newObj)` to extract originalNode and modifiedNode
2. Handle errors by returning `(fwk.Queue, err)`
3. Get constraints for the pod
4. Determine if originalNode matches constraints: `originalNodeMatching = nodeLabelsMatchSpreadConstraints(originalNode.Labels, constraints)`
5. Determine if modifiedNode matches constraints: `modifiedNodeMatching = nodeLabelsMatchSpreadConstraints(modifiedNode.Labels, constraints)`
6. **Update case (both nodes non-nil)**:
   - If matching status changed (`originalNodeMatching != modifiedNodeMatching`): return `fwk.Queue`
   - If modifiedNode matches AND (topology key labels changed OR taints changed): return `fwk.Queue`
   - Otherwise: return `fwk.QueueSkip`
7. **Add case (only modifiedNode non-nil)**:
   - If node doesn't match: return `fwk.QueueSkip`
   - If node matches: return `fwk.Queue`
8. **Delete case (only originalNode non-nil)**:
   - If node didn't match: return `fwk.QueueSkip`
   - If node matched: return `fwk.Queue`

**isSchedulableAfterPodChange:**
1. Use `util.As[*v1.Pod](oldObj, newObj)` to extract originalPod and modifiedPod
2. Handle errors by returning `(fwk.Queue, err)`
3. Check if pods are involved: if neither `involvedInTopologySpreading(modifiedPod, pod)` nor `involvedInTopologySpreading(originalPod, pod)` is true, return `fwk.QueueSkip`
4. Get constraints for the pod
5. **Update case (both pods non-nil)**:
   - If same pod (pod.UID == modifiedPod.UID) AND tolerations changed AND `hasConstraintWithNodeTaintsPolicyHonor(constraints)`: return `fwk.Queue`
   - If labels unchanged: return `fwk.QueueSkip`
   - If labels changed but matching status unchanged for all constraints: return `fwk.QueueSkip`
   - If labels changed and matching status changed for any constraint: return `fwk.Queue`
6. **Add case (only modifiedPod non-nil)**:
   - If `podLabelsMatchSpreadConstraints(constraints, modifiedPod.Labels)`: return `fwk.Queue`
   - Otherwise: return `fwk.QueueSkip`
7. **Delete case (only originalPod non-nil)**:
   - If `podLabelsMatchSpreadConstraints(constraints, originalPod.Labels)`: return `fwk.Queue`
   - Otherwise: return `fwk.QueueSkip`

**Key Implementation Notes:**
- Use `equality.Semantic.DeepEqual()` to compare labels, tolerations, and taints
- Use `util.As[*v1.Node]` and `util.As[*v1.Pod]` for type conversion (handles both add/update/delete cases)
- Always check constraints before making decisions
- Log decisions at `logger.V(5).Info()` level for debugging

## Testing and Validation

### Running Tests
After implementing the functions, run the tests to validate your implementation:
```bash
cd pkg/scheduler/framework/plugins/podtopologyspread
go test -v
```

### Expected Test Files
The removed test files that should pass after correct implementation:
- `filtering_test.go` - Tests for PreFilter, Filter, state updates, and critical path management
- `scoring_test.go` - Tests for PreScore phase and scoring logic
- `plugin_test.go` - Tests for queueing hints and constraint extraction

### Test Coverage Target
The complete implementation should achieve approximately **19.5% test coverage** based on the baseline, but more importantly, **all tests should pass**.

### Common Test Failures
If tests are failing, check these common issues:
1. **Stub returns not replaced** - Ensure all `return nil, nil` or `return 0` stubs are replaced with actual logic
2. **Missing imports** - Add required imports as you implement each function
3. **Wrong error formats** - Use exact error message formats shown in "Function Return Value Patterns"
4. **Feature flag handling** - Check both legacy (feature disabled) and new (feature enabled) code paths
5. **Critical paths not updated** - Ensure update() is called whenever pod counts change
6. **Skew comparison** - Use `>` not `>=` when comparing skew to MaxSkew
7. **Nil LabelSelector handling** - When LabelSelector is nil, must return nothingSelector (matches zero pods), not a default selector
8. **Queue hints logic** - Carefully implement the conditional logic for when to return Queue vs QueueSkip
9. **involvedInTopologySpreading** - Must check both UID equality AND (NodeName present + same namespace)

## Common Pitfalls

### Empty Selector Handling
- Empty selectors match **zero pods**, not all pods
- `selector.Empty()` returns true for empty selectors
- Always check and return 0 in `countPodsMatchSelector()`
- When `metav1.LabelSelectorAsSelector(nil)` is called, it returns a `labels.nothingSelector{}`
- `labels.nothingSelector{}` is an empty selector that explicitly matches nothing
- Do NOT confuse with an "everything" selector - nil LabelSelector means "match nothing"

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

### Queueing Hints Return Values
- Must distinguish between `fwk.Queue` (re-queue pod) and `fwk.QueueSkip` (don't re-queue)
- Return `fwk.Queue` on errors to be safe
- Check `involvedInTopologySpreading()` early in `isSchedulableAfterPodChange()` to skip unrelated pods
- For node updates: both matching status change AND label/taint changes matter
- For pod updates: distinguish between same pod (UID match) and different pod
- Use `util.As[T]()` for type conversion - it handles nil cases automatically
- Empty constraints means no spreading required - but still need to handle queue hints correctly

### Nil LabelSelector Handling
- `metav1.LabelSelectorAsSelector(nil)` returns an empty selector (nothingSelector)
- Empty selector `.Empty()` returns true
- Empty selector `.Matches(anything)` returns false (matches zero pods)
- CRITICAL: If LabelSelector is nil, do NOT merge MatchLabelKeys - keep the nothingSelector unchanged
- Only merge MatchLabelKeys when LabelSelector is non-nil (has actual selector requirements)
