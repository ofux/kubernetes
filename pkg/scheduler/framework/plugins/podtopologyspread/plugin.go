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

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	appslisters "k8s.io/client-go/listers/apps/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/validation"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"
	"k8s.io/kubernetes/pkg/scheduler/util"
)

const (
	// ErrReasonConstraintsNotMatch is used for PodTopologySpread filter error.
	ErrReasonConstraintsNotMatch = "node(s) didn't match pod topology spread constraints"
	// ErrReasonNodeLabelNotMatch is used when the node doesn't hold the required label.
	ErrReasonNodeLabelNotMatch = ErrReasonConstraintsNotMatch + " (missing required label)"
)

var systemDefaultConstraints = []v1.TopologySpreadConstraint{
	{
		TopologyKey:       v1.LabelHostname,
		WhenUnsatisfiable: v1.ScheduleAnyway,
		MaxSkew:           3,
	},
	{
		TopologyKey:       v1.LabelTopologyZone,
		WhenUnsatisfiable: v1.ScheduleAnyway,
		MaxSkew:           5,
	},
}

// PodTopologySpread is a plugin that ensures pod's topologySpreadConstraints is satisfied.
type PodTopologySpread struct {
	systemDefaulted                              bool
	parallelizer                                 fwk.Parallelizer
	defaultConstraints                           []v1.TopologySpreadConstraint
	sharedLister                                 fwk.SharedLister
	services                                     corelisters.ServiceLister
	replicationCtrls                             corelisters.ReplicationControllerLister
	replicaSets                                  appslisters.ReplicaSetLister
	statefulSets                                 appslisters.StatefulSetLister
	enableNodeInclusionPolicyInPodTopologySpread bool
	enableMatchLabelKeysInPodTopologySpread      bool
	enableSchedulingQueueHint                    bool
}

var _ fwk.PreFilterPlugin = &PodTopologySpread{}
var _ fwk.FilterPlugin = &PodTopologySpread{}
var _ fwk.PreScorePlugin = &PodTopologySpread{}
var _ fwk.ScorePlugin = &PodTopologySpread{}
var _ fwk.EnqueueExtensions = &PodTopologySpread{}

// Name is the name of the plugin used in the plugin registry and configurations.
const Name = names.PodTopologySpread

// Name returns name of the plugin. It is used in logs, etc.
func (pl *PodTopologySpread) Name() string {
	return Name
}

// New initializes a new plugin and returns it.
func New(_ context.Context, plArgs runtime.Object, h fwk.Handle, fts feature.Features) (fwk.Plugin, error) {
	if h.SnapshotSharedLister() == nil {
		return nil, fmt.Errorf("SnapshotSharedlister is nil")
	}
	args, err := getArgs(plArgs)
	if err != nil {
		return nil, err
	}
	if err := validation.ValidatePodTopologySpreadArgs(nil, &args); err != nil {
		return nil, err
	}
	pl := &PodTopologySpread{
		parallelizer:       h.Parallelizer(),
		sharedLister:       h.SnapshotSharedLister(),
		defaultConstraints: args.DefaultConstraints,
		enableNodeInclusionPolicyInPodTopologySpread: fts.EnableNodeInclusionPolicyInPodTopologySpread,
		enableMatchLabelKeysInPodTopologySpread:      fts.EnableMatchLabelKeysInPodTopologySpread,
		enableSchedulingQueueHint:                    fts.EnableSchedulingQueueHint,
	}
	if args.DefaultingType == config.SystemDefaulting {
		pl.defaultConstraints = systemDefaultConstraints
		pl.systemDefaulted = true
	}
	if len(pl.defaultConstraints) != 0 {
		if h.SharedInformerFactory() == nil {
			return nil, fmt.Errorf("SharedInformerFactory is nil")
		}
		pl.setListers(h.SharedInformerFactory())
	}
	return pl, nil
}

func getArgs(obj runtime.Object) (config.PodTopologySpreadArgs, error) {
	ptr, ok := obj.(*config.PodTopologySpreadArgs)
	if !ok {
		return config.PodTopologySpreadArgs{}, fmt.Errorf("want args to be of type PodTopologySpreadArgs, got %T", obj)
	}
	return *ptr, nil
}

func (pl *PodTopologySpread) setListers(factory informers.SharedInformerFactory) {
	pl.services = factory.Core().V1().Services().Lister()
	pl.replicationCtrls = factory.Core().V1().ReplicationControllers().Lister()
	pl.replicaSets = factory.Apps().V1().ReplicaSets().Lister()
	pl.statefulSets = factory.Apps().V1().StatefulSets().Lister()
}

// EventsToRegister returns the possible events that may make a Pod
// failed by this plugin schedulable.
func (pl *PodTopologySpread) EventsToRegister(_ context.Context) ([]fwk.ClusterEventWithHint, error) {
	podActionType := fwk.Add | fwk.UpdatePodLabel | fwk.Delete
	if pl.enableSchedulingQueueHint {
		// When the QueueingHint feature is enabled, the scheduling queue uses Pod/Update Queueing Hint
		// to determine whether a Pod's update makes the Pod schedulable or not.
		// https://github.com/kubernetes/kubernetes/pull/122234
		// (If not, the scheduling queue always retries the unschedulable Pods when they're updated.)
		//
		// The Pod rejected by this plugin can be schedulable when the Pod has a spread constraint with NodeTaintsPolicy:Honor
		// and has got a new toleration.
		// So, we add UpdatePodToleration here only when QHint is enabled.
		podActionType = fwk.Add | fwk.UpdatePodLabel | fwk.UpdatePodToleration | fwk.Delete
	}

	return []fwk.ClusterEventWithHint{
		// All ActionType includes the following events:
		// - Add. An unschedulable Pod may fail due to violating topology spread constraints,
		// adding an assigned Pod may make it schedulable.
		// - UpdatePodLabel. Updating on an existing Pod's labels (e.g., removal) may make
		// an unschedulable Pod schedulable.
		// - Delete. An unschedulable Pod may fail due to violating an existing Pod's topology spread constraints,
		// deleting an existing Pod may make it schedulable.
		{Event: fwk.ClusterEvent{Resource: fwk.Pod, ActionType: podActionType}, QueueingHintFn: pl.isSchedulableAfterPodChange},
		// Node add|delete|update maybe lead an topology key changed,
		// and make these pod in scheduling schedulable or unschedulable.
		{Event: fwk.ClusterEvent{Resource: fwk.Node, ActionType: fwk.Add | fwk.Delete | fwk.UpdateNodeLabel | fwk.UpdateNodeTaint}, QueueingHintFn: pl.isSchedulableAfterNodeChange},
	}, nil
}

func involvedInTopologySpreading(incomingPod, podWithSpreading *v1.Pod) bool {
	if incomingPod.UID == podWithSpreading.UID {
		return true
	}
	if incomingPod.Spec.NodeName != "" && incomingPod.Namespace == podWithSpreading.Namespace {
		return true
	}
	return false
}

func hasConstraintWithNodeTaintsPolicyHonor(constraints []topologySpreadConstraint) bool {
	for _, constraint := range constraints {
		if constraint.NodeTaintsPolicy == v1.NodeInclusionPolicyHonor {
			return true
		}
	}
	return false
}

func (pl *PodTopologySpread) isSchedulableAfterPodChange(logger klog.Logger, pod *v1.Pod, oldObj, newObj interface{}) (fwk.QueueingHint, error) {
	originalPod, modifiedPod, err := util.As[*v1.Pod](oldObj, newObj)
	if err != nil {
		return fwk.Queue, err
	}

	// Check if pods are involved
	var involved bool
	if modifiedPod != nil && involvedInTopologySpreading(modifiedPod, pod) {
		involved = true
	}
	if originalPod != nil && involvedInTopologySpreading(originalPod, pod) {
		involved = true
	}
	if !involved {
		logger.V(5).Info("pod is not involved in topology spreading", "pod", klog.KObj(pod))
		return fwk.QueueSkip, nil
	}

	constraints, err := pl.getConstraints(pod)
	if err != nil {
		return fwk.Queue, err
	}

	// Update case (both pods non-nil)
	if originalPod != nil && modifiedPod != nil {
		// Same pod - check tolerations
		if pod.UID == modifiedPod.UID {
			if !equality.Semantic.DeepEqual(originalPod.Spec.Tolerations, modifiedPod.Spec.Tolerations) {
				if hasConstraintWithNodeTaintsPolicyHonor(constraints) {
					logger.V(5).Info("pod tolerations changed and has constraint with NodeTaintsPolicy=Honor", "pod", klog.KObj(pod))
					return fwk.Queue, nil
				}
			}
			logger.V(5).Info("same pod but no relevant changes", "pod", klog.KObj(pod))
			return fwk.QueueSkip, nil
		}

		// Different pod - check labels
		if equality.Semantic.DeepEqual(originalPod.Labels, modifiedPod.Labels) {
			logger.V(5).Info("pod labels unchanged", "pod", klog.KObj(pod), "modifiedPod", klog.KObj(modifiedPod))
			return fwk.QueueSkip, nil
		}

		// Check if matching status changed for any constraint
		originalMatches := podLabelsMatchSpreadConstraints(constraints, labels.Set(originalPod.Labels))
		modifiedMatches := podLabelsMatchSpreadConstraints(constraints, labels.Set(modifiedPod.Labels))
		if originalMatches != modifiedMatches {
			logger.V(5).Info("pod label matching status changed", "pod", klog.KObj(pod), "modifiedPod", klog.KObj(modifiedPod))
			return fwk.Queue, nil
		}

		logger.V(5).Info("pod labels changed but matching status unchanged", "pod", klog.KObj(pod), "modifiedPod", klog.KObj(modifiedPod))
		return fwk.QueueSkip, nil
	}

	// Add case (only modifiedPod non-nil)
	if modifiedPod != nil {
		if podLabelsMatchSpreadConstraints(constraints, labels.Set(modifiedPod.Labels)) {
			logger.V(5).Info("added pod matches constraints", "pod", klog.KObj(pod), "addedPod", klog.KObj(modifiedPod))
			return fwk.Queue, nil
		}
		logger.V(5).Info("added pod doesn't match constraints", "pod", klog.KObj(pod), "addedPod", klog.KObj(modifiedPod))
		return fwk.QueueSkip, nil
	}

	// Delete case (only originalPod non-nil)
	if podLabelsMatchSpreadConstraints(constraints, labels.Set(originalPod.Labels)) {
		logger.V(5).Info("deleted pod matched constraints", "pod", klog.KObj(pod), "deletedPod", klog.KObj(originalPod))
		return fwk.Queue, nil
	}
	logger.V(5).Info("deleted pod didn't match constraints", "pod", klog.KObj(pod), "deletedPod", klog.KObj(originalPod))
	return fwk.QueueSkip, nil
}

func (pl *PodTopologySpread) getConstraints(pod *v1.Pod) ([]topologySpreadConstraint, error) {
	if len(pod.Spec.TopologySpreadConstraints) > 0 {
		return pl.filterTopologySpreadConstraints(pod.Spec.TopologySpreadConstraints, pod.Labels, v1.DoNotSchedule)
	}
	return pl.buildDefaultConstraints(pod, v1.DoNotSchedule)
}

func (pl *PodTopologySpread) isSchedulableAfterNodeChange(logger klog.Logger, pod *v1.Pod, oldObj, newObj interface{}) (fwk.QueueingHint, error) {
	originalNode, modifiedNode, err := util.As[*v1.Node](oldObj, newObj)
	if err != nil {
		return fwk.Queue, err
	}

	constraints, err := pl.getConstraints(pod)
	if err != nil {
		return fwk.Queue, err
	}

	var originalNodeMatching, modifiedNodeMatching bool
	if originalNode != nil {
		originalNodeMatching = nodeLabelsMatchSpreadConstraints(originalNode.Labels, constraints)
	}
	if modifiedNode != nil {
		modifiedNodeMatching = nodeLabelsMatchSpreadConstraints(modifiedNode.Labels, constraints)
	}

	// Update case (both nodes non-nil)
	if originalNode != nil && modifiedNode != nil {
		// If matching status changed
		if originalNodeMatching != modifiedNodeMatching {
			logger.V(5).Info("node matching status changed", "pod", klog.KObj(pod), "node", klog.KObj(modifiedNode))
			return fwk.Queue, nil
		}
		// If modifiedNode matches AND (topology key labels changed OR taints changed)
		if modifiedNodeMatching {
			if checkTopologyKeyLabelsChanged(originalNode.Labels, modifiedNode.Labels, constraints) {
				logger.V(5).Info("topology key labels changed", "pod", klog.KObj(pod), "node", klog.KObj(modifiedNode))
				return fwk.Queue, nil
			}
			if !equality.Semantic.DeepEqual(originalNode.Spec.Taints, modifiedNode.Spec.Taints) {
				logger.V(5).Info("node taints changed", "pod", klog.KObj(pod), "node", klog.KObj(modifiedNode))
				return fwk.Queue, nil
			}
		}
		logger.V(5).Info("node update is not relevant", "pod", klog.KObj(pod), "node", klog.KObj(modifiedNode))
		return fwk.QueueSkip, nil
	}

	// Add case (only modifiedNode non-nil)
	if modifiedNode != nil {
		if !modifiedNodeMatching {
			logger.V(5).Info("added node doesn't match constraints", "pod", klog.KObj(pod), "node", klog.KObj(modifiedNode))
			return fwk.QueueSkip, nil
		}
		logger.V(5).Info("added node matches constraints", "pod", klog.KObj(pod), "node", klog.KObj(modifiedNode))
		return fwk.Queue, nil
	}

	// Delete case (only originalNode non-nil)
	if !originalNodeMatching {
		logger.V(5).Info("deleted node didn't match constraints", "pod", klog.KObj(pod), "node", klog.KObj(originalNode))
		return fwk.QueueSkip, nil
	}
	logger.V(5).Info("deleted node matched constraints", "pod", klog.KObj(pod), "node", klog.KObj(originalNode))
	return fwk.Queue, nil
}

func checkTopologyKeyLabelsChanged(originalLabels, modifiedLabels map[string]string, constraints []topologySpreadConstraint) bool {
	for _, constraint := range constraints {
		if originalLabels[constraint.TopologyKey] != modifiedLabels[constraint.TopologyKey] {
			return true
		}
	}
	return false
}
