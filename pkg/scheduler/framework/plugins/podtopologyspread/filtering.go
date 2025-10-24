/*
Copyright 2019 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package podtopologyspread

import (
	"context"
	"fmt"
	"maps"
	"math"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/klog/v2"
)

const preFilterStateKey = "PreFilter" + Name

// preFilterState computed at PreFilter and used at Filter.
// It combines CriticalPaths and TpValueToMatchNum to represent:
// (1) critical paths where the least pods are matched on each spread constraint.
// (2) number of pods matched on each spread constraint.
// A nil preFilterState denotes it's not set at all (in PreFilter phase);
// An empty preFilterState object denotes it's a legit state and is set in PreFilter phase.
// Fields are exported for comparison during testing.
type preFilterState struct {
	Constraints []topologySpreadConstraint
	// CriticalPaths is a slice indexed by constraint index.
	// Per each entry, we record 2 critical paths instead of all critical paths.
	// CriticalPaths[i][0].MatchNum always holds the minimum matching number.
	// CriticalPaths[i][1].MatchNum is always greater or equal to CriticalPaths[i][0].MatchNum, but
	// it's not guaranteed to be the 2nd minimum match number.
	CriticalPaths []*criticalPaths
	// TpValueToMatchNum is a slice indexed by constraint index.
	// Each entry is keyed with topology value, and valued with the number of matching pods.
	TpValueToMatchNum []map[string]int
}

func (s *preFilterState) minMatchNum(constraintID int, minDomains int32) (int, error) {
	if constraintID < 0 || constraintID >= len(s.TpValueToMatchNum) {
		return 0, nil
	}

	numDomains := len(s.TpValueToMatchNum[constraintID])
	if int32(numDomains) < minDomains {
		return 0, nil
	}

	return s.CriticalPaths[constraintID][0].MatchNum, nil
}

func (s *preFilterState) Clone() fwk.StateData {
	if s == nil {
		return nil
	}

	copy := &preFilterState{
		Constraints:       s.Constraints, // Shared, not copied
		CriticalPaths:     make([]*criticalPaths, len(s.CriticalPaths)),
		TpValueToMatchNum: make([]map[string]int, len(s.TpValueToMatchNum)),
	}

	for i := range s.CriticalPaths {
		copy.CriticalPaths[i] = &criticalPaths{
			s.CriticalPaths[i][0],
			s.CriticalPaths[i][1],
		}
	}

	for i := range s.TpValueToMatchNum {
		copy.TpValueToMatchNum[i] = maps.Clone(s.TpValueToMatchNum[i])
	}

	return copy
}

// CAVEAT: the reason that `[2]criticalPath` can work is based on the implementation of current
// preemption algorithm, in particular the following 2 facts:
// Fact 1: we only preempt pods on the same node, instead of pods on multiple nodes.
// Fact 2: each node is evaluated on a separate copy of the preFilterState during its preemption cycle.
// If we plan to turn to a more complex algorithm like "arbitrary pods on multiple nodes", this
// structure needs to be revisited.
// Fields are exported for comparison during testing.
type criticalPaths [2]struct {
	// TopologyValue denotes the topology value mapping to topology key.
	TopologyValue string
	// MatchNum denotes the number of matching pods.
	MatchNum int
}

func newCriticalPaths() *criticalPaths {
	return &criticalPaths{{MatchNum: math.MaxInt32}, {MatchNum: math.MaxInt32}}
}

func (p *criticalPaths) update(tpVal string, num int) {
	// Check if topologyValue exists in paths[0] or paths[1]
	if p[0].TopologyValue == tpVal {
		p[0].MatchNum = num
		if p[0].MatchNum > p[1].MatchNum {
			p[0], p[1] = p[1], p[0]
		}
		return
	}
	if p[1].TopologyValue == tpVal {
		p[1].MatchNum = num
		if p[0].MatchNum > p[1].MatchNum {
			p[0], p[1] = p[1], p[0]
		}
		return
	}

	// TopologyValue doesn't exist
	if num < p[0].MatchNum {
		// Move paths[0] to paths[1], set paths[0] to new value
		p[1] = p[0]
		p[0] = struct {
			TopologyValue string
			MatchNum      int
		}{TopologyValue: tpVal, MatchNum: num}
	} else if num < p[1].MatchNum {
		// Set paths[1] to new value
		p[1] = struct {
			TopologyValue string
			MatchNum      int
		}{TopologyValue: tpVal, MatchNum: num}
	}
}

func (pl *PodTopologySpread) PreFilter(ctx context.Context, cycleState fwk.CycleState, pod *v1.Pod, nodes []fwk.NodeInfo) (*fwk.PreFilterResult, *fwk.Status) {
	s, err := pl.calPreFilterState(ctx, pod, nodes)
	if err != nil {
		return nil, fwk.AsStatus(err)
	}

	if len(s.Constraints) == 0 {
		return nil, fwk.NewStatus(fwk.Skip)
	}

	cycleState.Write(preFilterStateKey, s)
	return nil, nil
}

// PreFilterExtensions returns prefilter extensions, pod add and remove.
func (pl *PodTopologySpread) PreFilterExtensions() fwk.PreFilterExtensions {
	return pl
}

func (pl *PodTopologySpread) AddPod(ctx context.Context, cycleState fwk.CycleState, podToSchedule *v1.Pod, podInfoToAdd fwk.PodInfo, nodeInfo fwk.NodeInfo) *fwk.Status {
	s, err := getPreFilterState(cycleState)
	if err != nil {
		return fwk.AsStatus(err)
	}
	pl.updateWithPod(s, podInfoToAdd.GetPod(), podToSchedule, nodeInfo.Node(), 1)
	return nil
}

func (pl *PodTopologySpread) RemovePod(ctx context.Context, cycleState fwk.CycleState, podToSchedule *v1.Pod, podInfoToRemove fwk.PodInfo, nodeInfo fwk.NodeInfo) *fwk.Status {
	s, err := getPreFilterState(cycleState)
	if err != nil {
		return fwk.AsStatus(err)
	}
	pl.updateWithPod(s, podInfoToRemove.GetPod(), podToSchedule, nodeInfo.Node(), -1)
	return nil
}

func (pl *PodTopologySpread) updateWithPod(s *preFilterState, updatedPod, preemptorPod *v1.Pod, node *v1.Node, delta int) {
	if s == nil || updatedPod == nil || node == nil {
		return
	}
	if updatedPod.Namespace != preemptorPod.Namespace {
		return
	}
	if updatedPod.DeletionTimestamp != nil {
		return
	}

	if !nodeLabelsMatchSpreadConstraints(node.Labels, s.Constraints) {
		return
	}

	requiredNodeAffinity := nodeaffinity.GetRequiredNodeAffinity(preemptorPod)

	// If feature disabled (legacy mode), check node affinity only
	if !pl.enableNodeInclusionPolicyInPodTopologySpread {
		if match, _ := requiredNodeAffinity.Match(node); !match {
			return
		}
	}

	podLabels := labels.Set(updatedPod.Labels)

	for i, constraint := range s.Constraints {
		if !constraint.Selector.Matches(podLabels) {
			continue
		}

		// If feature enabled, check inclusion policies
		if pl.enableNodeInclusionPolicyInPodTopologySpread {
			if !constraint.matchNodeInclusionPolicies(preemptorPod, node, requiredNodeAffinity) {
				continue
			}
		}

		topologyValue := node.Labels[constraint.TopologyKey]
		s.TpValueToMatchNum[i][topologyValue] += delta
		s.CriticalPaths[i].update(topologyValue, s.TpValueToMatchNum[i][topologyValue])
	}
}

func getPreFilterState(cycleState fwk.CycleState) (*preFilterState, error) {
	c, err := cycleState.Read(preFilterStateKey)
	if err != nil {
		return nil, fmt.Errorf("reading %q from cycleState: %w", preFilterStateKey, err)
	}

	s, ok := c.(*preFilterState)
	if !ok {
		return nil, fmt.Errorf("%+v convert to podtopologyspread.preFilterState error", c)
	}
	return s, nil
}

type topologyCount struct {
	topologyValue string
	constraintID  int
	count         int
}

func (pl *PodTopologySpread) calPreFilterState(ctx context.Context, pod *v1.Pod, allNodes []fwk.NodeInfo) (*preFilterState, error) {
	constraints, err := pl.getConstraints(pod)
	if err != nil {
		return nil, err
	}
	if len(constraints) == 0 {
		return &preFilterState{}, nil
	}

	s := &preFilterState{
		Constraints:       constraints,
		CriticalPaths:     make([]*criticalPaths, len(constraints)),
		TpValueToMatchNum: make([]map[string]int, len(constraints)),
	}

	for i := range constraints {
		s.CriticalPaths[i] = newCriticalPaths()
		s.TpValueToMatchNum[i] = make(map[string]int)
	}

	// Get required node affinity for the pod
	requiredNodeAffinity := nodeaffinity.GetRequiredNodeAffinity(pod)

	processNode := func(n int) {
		nodeInfo := allNodes[n]
		node := nodeInfo.Node()

		// If feature disabled (legacy mode), check node affinity
		if !pl.enableNodeInclusionPolicyInPodTopologySpread {
			if match, _ := requiredNodeAffinity.Match(node); !match {
				return
			}
		}

		// Check if node has all required topology keys
		if !nodeLabelsMatchSpreadConstraints(node.Labels, constraints) {
			return
		}

		for i, constraint := range constraints {
			// Check inclusion policies if feature enabled
			if pl.enableNodeInclusionPolicyInPodTopologySpread {
				if !constraint.matchNodeInclusionPolicies(pod, node, requiredNodeAffinity) {
					continue
				}
			}

			topologyValue := node.Labels[constraint.TopologyKey]
			count := countPodsMatchSelector(nodeInfo.GetPods(), constraint.Selector, pod.Namespace)

			s.TpValueToMatchNum[i][topologyValue] += count
		}
	}

	pl.parallelizer.Until(ctx, len(allNodes), processNode, pl.Name())

	// Update critical paths with collected counts
	for i := range constraints {
		for topologyValue, count := range s.TpValueToMatchNum[i] {
			s.CriticalPaths[i].update(topologyValue, count)
		}
	}

	return s, nil
}

func (pl *PodTopologySpread) Filter(ctx context.Context, cycleState fwk.CycleState, pod *v1.Pod, nodeInfo fwk.NodeInfo) *fwk.Status {
	s, err := getPreFilterState(cycleState)
	if err != nil {
		return fwk.AsStatus(err)
	}

	if len(s.Constraints) == 0 {
		return nil
	}

	node := nodeInfo.Node()
	podLabels := labels.Set(pod.Labels)

	for i, constraint := range s.Constraints {
		// Check if node has topology key
		topologyValue, ok := node.Labels[constraint.TopologyKey]
		if !ok {
			klog.V(5).InfoS("node doesn't have required label", "node", klog.KObj(node), "label", constraint.TopologyKey)
			return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, ErrReasonNodeLabelNotMatch)
		}

		// Get matchNum from state
		matchNum := s.TpValueToMatchNum[i][topologyValue]

		// Calculate selfMatchNum
		selfMatchNum := 0
		if constraint.Selector.Matches(podLabels) {
			selfMatchNum = 1
		}

		// Get minMatchNum
		minMatchNum, err := s.minMatchNum(i, constraint.MinDomains)
		if err != nil {
			return fwk.AsStatus(err)
		}

		// Calculate skew
		skew := matchNum + selfMatchNum - minMatchNum

		if skew > int(constraint.MaxSkew) {
			klog.V(5).InfoS("node failed spread constraint", "node", klog.KObj(node), "constraint", constraint, "skew", skew)
			return fwk.NewStatus(fwk.Unschedulable, ErrReasonConstraintsNotMatch)
		}
	}

	return nil
}

func sizeHeuristic(nodes int, constraint topologySpreadConstraint) int {
	if constraint.TopologyKey == v1.LabelHostname {
		return nodes
	}
	return 0
}
