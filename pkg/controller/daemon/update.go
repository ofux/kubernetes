/*
Copyright 2017 The Kubernetes Authors.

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

package daemon

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"sort"

	"k8s.io/klog/v2"

	apps "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/json"
	podutil "k8s.io/kubernetes/pkg/api/v1/pod"
	"k8s.io/kubernetes/pkg/controller"
	"k8s.io/kubernetes/pkg/controller/daemon/util"
	labelsutil "k8s.io/kubernetes/pkg/util/labels"
)

func (dsc *DaemonSetsController) rollingUpdate(ctx context.Context, ds *apps.DaemonSet, nodeList []*v1.Node, hash string) error {
	logger := klog.FromContext(ctx)

	// Get all daemon pods
	nodeToDaemonPods, err := dsc.getNodesToDaemonPods(ctx, ds, false)
	if err != nil {
		return fmt.Errorf("couldn't get node to daemon pod mapping for daemon set %q: %v", ds.Name, err)
	}

	// Get desired and current counts
	desiredNumberScheduled, _, _, err := dsc.updatedDesiredNodeCounts(ctx, ds, nodeList, nodeToDaemonPods)
	if err != nil {
		return fmt.Errorf("couldn't get desired node counts for daemon set %q: %v", ds.Name, err)
	}

	// Calculate maxSurge and maxUnavailable
	maxSurge, err := util.SurgeCount(ds, desiredNumberScheduled)
	if err != nil {
		return fmt.Errorf("couldn't get surge count for daemon set %q: %v", ds.Name, err)
	}

	maxUnavailable, err := util.UnavailableCount(ds, desiredNumberScheduled)
	if err != nil {
		return fmt.Errorf("couldn't get unavailable count for daemon set %q: %v", ds.Name, err)
	}

	// Apply default fallback: if both are 0 and we have nodes, use maxUnavailable=1
	if maxSurge == 0 && maxUnavailable == 0 && desiredNumberScheduled > 0 {
		maxUnavailable = 1
	}

	// Get template generation for backward compatibility
	generation, err := util.GetTemplateGeneration(ds)
	if err != nil {
		generation = nil
	}

	// Decide which strategy to use based on maxSurge
	if maxSurge > 0 {
		// Surge strategy
		return dsc.rollingSurgeUpdate(ctx, ds, nodeList, hash, maxSurge, desiredNumberScheduled, nodeToDaemonPods, generation, logger)
	}

	// No-surge strategy
	return dsc.rollingNoSurgeUpdate(ctx, ds, nodeList, hash, maxUnavailable, nodeToDaemonPods, generation, logger)
}

func (dsc *DaemonSetsController) rollingNoSurgeUpdate(
	ctx context.Context,
	ds *apps.DaemonSet,
	nodeList []*v1.Node,
	hash string,
	maxUnavailable int,
	nodeToDaemonPods map[string][]*v1.Pod,
	generation *int64,
	logger klog.Logger,
) error {
	// Count unavailable pods
	var numUnavailable int
	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		daemonPods, exists := nodeToDaemonPods[node.Name]

		// Nodes where we should run but have no pods or both old and new pods
		if shouldRun {
			if !exists || len(daemonPods) == 0 {
				numUnavailable++
				continue
			}

			newPod, oldPod, _ := findUpdatedPodsOnNode(ds, daemonPods, hash)

			// Node has both old and new pods - count as unavailable
			if newPod != nil && oldPod != nil {
				numUnavailable++
				continue
			}

			// Node has only new pod and it's unavailable
			if newPod != nil && oldPod == nil {
				if !podutil.IsPodAvailable(newPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
					numUnavailable++
				}
				continue
			}

			// Check for excess pods (multiple old or multiple new)
			var oldCount, newCount int
			for _, pod := range daemonPods {
				if pod.DeletionTimestamp != nil {
					continue
				}
				if util.IsPodUpdated(pod, hash, generation) {
					newCount++
				} else {
					oldCount++
				}
			}
			if oldCount > 1 || newCount > 1 {
				numUnavailable++
			}
		}
	}

	// Select old pods to delete
	var podsToDelete []string
	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		daemonPods, exists := nodeToDaemonPods[node.Name]
		if !exists || len(daemonPods) == 0 {
			continue
		}

		// Check for excess pods - skip these nodes (let manage loop handle)
		var oldCount, newCount int
		for _, pod := range daemonPods {
			if pod.DeletionTimestamp != nil {
				continue
			}
			if util.IsPodUpdated(pod, hash, generation) {
				newCount++
			} else {
				oldCount++
			}
		}
		if oldCount > 1 || newCount > 1 {
			continue
		}

		_, oldPod, _ := findUpdatedPodsOnNode(ds, daemonPods, hash)

		// Always delete unavailable old pods
		if oldPod != nil && !podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
			podsToDelete = append(podsToDelete, oldPod.Name)
			continue
		}

		// Delete available old pods if we're under maxUnavailable
		if oldPod != nil && podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
			if numUnavailable < maxUnavailable {
				// For sunsetted nodes (shouldRun=false), still respect maxUnavailable
				podsToDelete = append(podsToDelete, oldPod.Name)
				numUnavailable++
				continue
			}
		}

		// Handle sunsetted nodes - delete unavailable old pods immediately
		if !shouldRun && oldPod != nil && !podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
			podsToDelete = append(podsToDelete, oldPod.Name)
		}
	}

	// Delete selected pods
	for _, podName := range podsToDelete {
		logger.V(5).Info("Deleting pod for rolling update", "pod", podName, "daemonset", klog.KObj(ds))
		if err := dsc.podControl.DeletePod(ctx, ds.Namespace, podName, ds); err != nil {
			return err
		}
	}

	return nil
}

func (dsc *DaemonSetsController) rollingSurgeUpdate(
	ctx context.Context,
	ds *apps.DaemonSet,
	nodeList []*v1.Node,
	hash string,
	maxSurge int,
	desiredNumberScheduled int,
	nodeToDaemonPods map[string][]*v1.Pod,
	generation *int64,
	logger klog.Logger,
) error {
	// Count surging pods and available pods
	var numSurge, numAvailable int

	for _, node := range nodeList {
		daemonPods, exists := nodeToDaemonPods[node.Name]

		if !exists || len(daemonPods) == 0 {
			continue
		}

		newPod, oldPod, _ := findUpdatedPodsOnNode(ds, daemonPods, hash)

		// Count surging: unavailable new pods on nodes with old pods
		if newPod != nil && oldPod != nil {
			if !podutil.IsPodAvailable(newPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
				numSurge++
			}
		}

		// Count excess pods as surging
		var oldCount, newCount int
		for _, pod := range daemonPods {
			if pod.DeletionTimestamp != nil {
				continue
			}
			if util.IsPodUpdated(pod, hash, generation) {
				newCount++
			} else {
				oldCount++
			}
		}
		if oldCount > 1 || newCount > 1 {
			numSurge++
		}

		// Count available old pods (including sunsetted nodes)
		if oldPod != nil && podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
			numAvailable++
		}

		// Count available new pods on nodes without old pods
		if newPod != nil && oldPod == nil && podutil.IsPodAvailable(newPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
			numAvailable++
		}
	}

	// Create new pods where needed
	var podsToCreate []string
	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		if !shouldRun {
			continue
		}

		daemonPods, exists := nodeToDaemonPods[node.Name]
		if !exists || len(daemonPods) == 0 {
			continue
		}

		newPod, oldPod, _ := findUpdatedPodsOnNode(ds, daemonPods, hash)

		// Skip if we already have a new pod
		if newPod != nil {
			continue
		}

		// Only have an old pod
		if oldPod != nil {
			// Always create new pods on nodes with unavailable old pods
			if !podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
				podsToCreate = append(podsToCreate, node.Name)
				numSurge++
				continue
			}

			// Create new pods on nodes with available old pods until numSurge = maxSurge
			if numSurge < maxSurge {
				podsToCreate = append(podsToCreate, node.Name)
				numSurge++
			}
		}
	}

	// Create pods
	for _, nodeName := range podsToCreate {
		logger.V(5).Info("Creating new pod for rolling update", "node", nodeName, "daemonset", klog.KObj(ds))
		template := util.CreatePodTemplate(ds.Spec.Template, generation, hash)
		template.Spec.Affinity = util.ReplaceDaemonSetPodNodeNameNodeAffinity(template.Spec.Affinity, nodeName)
		if err := dsc.podControl.CreatePods(ctx, ds.Namespace, &template, ds, metav1.NewControllerRef(ds, controllerKind)); err != nil {
			return err
		}
	}

	// Delete old pods where new pod is available
	var podsToDelete []string
	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		daemonPods, exists := nodeToDaemonPods[node.Name]
		if !exists || len(daemonPods) == 0 {
			continue
		}

		newPod, oldPod, _ := findUpdatedPodsOnNode(ds, daemonPods, hash)

		// Delete old pod when new pod on same node becomes available
		if newPod != nil && oldPod != nil && podutil.IsPodAvailable(newPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
			podsToDelete = append(podsToDelete, oldPod.Name)
			continue
		}

		// Handle sunsetted nodes
		if !shouldRun && oldPod != nil {
			// Delete old pod immediately if unavailable
			if !podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
				podsToDelete = append(podsToDelete, oldPod.Name)
				continue
			}

			// Delete old pod if available AND numAvailable > desiredNumberScheduled
			if podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) && numAvailable > desiredNumberScheduled {
				podsToDelete = append(podsToDelete, oldPod.Name)
				numAvailable--
			}
		}
	}

	// Delete selected pods
	for _, podName := range podsToDelete {
		logger.V(5).Info("Deleting old pod for rolling update", "pod", podName, "daemonset", klog.KObj(ds))
		if err := dsc.podControl.DeletePod(ctx, ds.Namespace, podName, ds); err != nil {
			return err
		}
	}

	return nil
}

func findUpdatedPodsOnNode(ds *apps.DaemonSet, podsOnNode []*v1.Pod, hash string) (newPod, oldPod *v1.Pod, ok bool) {
	// Get template generation for backward compatibility
	generation, err := util.GetTemplateGeneration(ds)
	if err != nil {
		generation = nil
	}

	for _, pod := range podsOnNode {
		// Skip pods that are being deleted
		if pod.DeletionTimestamp != nil {
			continue
		}

		if util.IsPodUpdated(pod, hash, generation) {
			newPod = pod
		} else {
			oldPod = pod
		}
	}

	// Return ok=true if we have both new and old pods, or just one of them
	return newPod, oldPod, newPod != nil || oldPod != nil
}

// constructHistory finds all histories controlled by the given DaemonSet, and
// update current history revision number, or create current history if need to.
// It also deduplicates current history, and adds missing unique labels to existing histories.
func (dsc *DaemonSetsController) constructHistory(ctx context.Context, ds *apps.DaemonSet) (cur *apps.ControllerRevision, old []*apps.ControllerRevision, err error) {
	var histories []*apps.ControllerRevision
	var currentHistories []*apps.ControllerRevision
	histories, err = dsc.controlledHistories(ctx, ds)
	if err != nil {
		return nil, nil, err
	}
	for _, history := range histories {
		// Add the unique label if it's not already added to the history
		// We use history name instead of computing hash, so that we don't need to worry about hash collision
		if _, ok := history.Labels[apps.DefaultDaemonSetUniqueLabelKey]; !ok {
			toUpdate := history.DeepCopy()
			toUpdate.Labels[apps.DefaultDaemonSetUniqueLabelKey] = toUpdate.Name
			history, err = dsc.kubeClient.AppsV1().ControllerRevisions(ds.Namespace).Update(ctx, toUpdate, metav1.UpdateOptions{})
			if err != nil {
				return nil, nil, err
			}
		}
		// Compare histories with ds to separate cur and old history
		found := false
		found, err = Match(ds, history)
		if err != nil {
			return nil, nil, err
		}
		if found {
			currentHistories = append(currentHistories, history)
		} else {
			old = append(old, history)
		}
	}

	currRevision := maxRevision(old) + 1
	switch len(currentHistories) {
	case 0:
		// Create a new history if the current one isn't found
		cur, err = dsc.snapshot(ctx, ds, currRevision)
		if err != nil {
			return nil, nil, err
		}
	default:
		cur, err = dsc.dedupCurHistories(ctx, ds, currentHistories)
		if err != nil {
			return nil, nil, err
		}
		// Update revision number if necessary
		if cur.Revision < currRevision {
			toUpdate := cur.DeepCopy()
			toUpdate.Revision = currRevision
			_, err = dsc.kubeClient.AppsV1().ControllerRevisions(ds.Namespace).Update(ctx, toUpdate, metav1.UpdateOptions{})
			if err != nil {
				return nil, nil, err
			}
		}
	}
	return cur, old, err
}

func (dsc *DaemonSetsController) cleanupHistory(ctx context.Context, ds *apps.DaemonSet, old []*apps.ControllerRevision) error {
	// Include deleted terminal pods when maintaining history.
	nodesToDaemonPods, err := dsc.getNodesToDaemonPods(ctx, ds, true)
	if err != nil {
		return fmt.Errorf("couldn't get node to daemon pod mapping for daemon set %q: %v", ds.Name, err)
	}

	toKeep := int(*ds.Spec.RevisionHistoryLimit)
	toKill := len(old) - toKeep
	if toKill <= 0 {
		return nil
	}

	// Find all hashes of live pods
	liveHashes := make(map[string]bool)
	for _, pods := range nodesToDaemonPods {
		for _, pod := range pods {
			if hash := pod.Labels[apps.DefaultDaemonSetUniqueLabelKey]; len(hash) > 0 {
				liveHashes[hash] = true
			}
		}
	}

	// Clean up old history from smallest to highest revision (from oldest to newest)
	sort.Sort(historiesByRevision(old))
	for _, history := range old {
		if toKill <= 0 {
			break
		}
		if hash := history.Labels[apps.DefaultDaemonSetUniqueLabelKey]; liveHashes[hash] {
			continue
		}
		// Clean up
		err := dsc.kubeClient.AppsV1().ControllerRevisions(ds.Namespace).Delete(ctx, history.Name, metav1.DeleteOptions{})
		if err != nil {
			return err
		}
		toKill--
	}
	return nil
}

// maxRevision returns the max revision number of the given list of histories
func maxRevision(histories []*apps.ControllerRevision) int64 {
	max := int64(0)
	for _, history := range histories {
		if history.Revision > max {
			max = history.Revision
		}
	}
	return max
}

func (dsc *DaemonSetsController) dedupCurHistories(ctx context.Context, ds *apps.DaemonSet, curHistories []*apps.ControllerRevision) (*apps.ControllerRevision, error) {
	if len(curHistories) == 1 {
		return curHistories[0], nil
	}
	var maxRevision int64
	var keepCur *apps.ControllerRevision
	for _, cur := range curHistories {
		if cur.Revision >= maxRevision {
			keepCur = cur
			maxRevision = cur.Revision
		}
	}
	// Relabel pods before dedup
	pods, err := dsc.getDaemonPods(ctx, ds)
	if err != nil {
		return nil, err
	}
	for _, pod := range pods {
		if pod.Labels[apps.DefaultDaemonSetUniqueLabelKey] != keepCur.Labels[apps.DefaultDaemonSetUniqueLabelKey] {
			patchRaw := map[string]interface{}{
				"metadata": map[string]interface{}{
					"labels": map[string]interface{}{
						apps.DefaultDaemonSetUniqueLabelKey: keepCur.Labels[apps.DefaultDaemonSetUniqueLabelKey],
					},
				},
			}
			patchJSON, err := json.Marshal(patchRaw)
			if err != nil {
				return nil, err
			}
			_, err = dsc.kubeClient.CoreV1().Pods(ds.Namespace).Patch(ctx, pod.Name, types.MergePatchType, patchJSON, metav1.PatchOptions{})
			if err != nil {
				return nil, err
			}
		}
	}
	// Clean up duplicates
	for _, cur := range curHistories {
		if cur.Name == keepCur.Name {
			continue
		}
		// Remove duplicates
		err = dsc.kubeClient.AppsV1().ControllerRevisions(ds.Namespace).Delete(ctx, cur.Name, metav1.DeleteOptions{})
		if err != nil {
			return nil, err
		}
	}
	return keepCur, nil
}

// controlledHistories returns all ControllerRevisions controlled by the given DaemonSet.
// This also reconciles ControllerRef by adopting/orphaning.
// Note that returned histories are pointers to objects in the cache.
// If you want to modify one, you need to deep-copy it first.
func (dsc *DaemonSetsController) controlledHistories(ctx context.Context, ds *apps.DaemonSet) ([]*apps.ControllerRevision, error) {
	selector, err := metav1.LabelSelectorAsSelector(ds.Spec.Selector)
	if err != nil {
		return nil, err
	}

	// List all histories to include those that don't match the selector anymore
	// but have a ControllerRef pointing to the controller.
	histories, err := dsc.historyLister.ControllerRevisions(ds.Namespace).List(labels.Everything())
	if err != nil {
		return nil, err
	}
	// If any adoptions are attempted, we should first recheck for deletion with
	// an uncached quorum read sometime after listing Pods (see #42639).
	canAdoptFunc := controller.RecheckDeletionTimestamp(func(ctx context.Context) (metav1.Object, error) {
		fresh, err := dsc.kubeClient.AppsV1().DaemonSets(ds.Namespace).Get(ctx, ds.Name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		if fresh.UID != ds.UID {
			return nil, fmt.Errorf("original DaemonSet %v/%v is gone: got uid %v, wanted %v", ds.Namespace, ds.Name, fresh.UID, ds.UID)
		}
		return fresh, nil
	})
	// Use ControllerRefManager to adopt/orphan as needed.
	cm := controller.NewControllerRevisionControllerRefManager(dsc.crControl, ds, selector, controllerKind, canAdoptFunc)
	return cm.ClaimControllerRevisions(ctx, histories)
}

// Match check if the given DaemonSet's template matches the template stored in the given history.
func Match(ds *apps.DaemonSet, history *apps.ControllerRevision) (bool, error) {
	patch, err := getPatch(ds)
	if err != nil {
		return false, err
	}
	return bytes.Equal(patch, history.Data.Raw), nil
}

// getPatch returns a strategic merge patch that can be applied to restore a Daemonset to a
// previous version. If the returned error is nil the patch is valid. The current state that we save is just the
// PodSpecTemplate. We can modify this later to encompass more state (or less) and remain compatible with previously
// recorded patches.
func getPatch(ds *apps.DaemonSet) ([]byte, error) {
	dsBytes, err := json.Marshal(ds)
	if err != nil {
		return nil, err
	}
	var raw map[string]interface{}
	err = json.Unmarshal(dsBytes, &raw)
	if err != nil {
		return nil, err
	}
	objCopy := make(map[string]interface{})
	specCopy := make(map[string]interface{})

	// Create a patch of the DaemonSet that replaces spec.template
	spec := raw["spec"].(map[string]interface{})
	template := spec["template"].(map[string]interface{})
	specCopy["template"] = template
	template["$patch"] = "replace"
	objCopy["spec"] = specCopy
	patch, err := json.Marshal(objCopy)
	return patch, err
}

func (dsc *DaemonSetsController) snapshot(ctx context.Context, ds *apps.DaemonSet, revision int64) (*apps.ControllerRevision, error) {
	patch, err := getPatch(ds)
	if err != nil {
		return nil, err
	}
	hash := controller.ComputeHash(&ds.Spec.Template, ds.Status.CollisionCount)
	name := ds.Name + "-" + hash
	history := &apps.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       ds.Namespace,
			Labels:          labelsutil.CloneAndAddLabel(ds.Spec.Template.Labels, apps.DefaultDaemonSetUniqueLabelKey, hash),
			Annotations:     ds.Annotations,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(ds, controllerKind)},
		},
		Data:     runtime.RawExtension{Raw: patch},
		Revision: revision,
	}

	history, err = dsc.kubeClient.AppsV1().ControllerRevisions(ds.Namespace).Create(ctx, history, metav1.CreateOptions{})
	if outerErr := err; errors.IsAlreadyExists(outerErr) {
		logger := klog.FromContext(ctx)
		// TODO: Is it okay to get from historyLister?
		existedHistory, getErr := dsc.kubeClient.AppsV1().ControllerRevisions(ds.Namespace).Get(ctx, name, metav1.GetOptions{})
		if getErr != nil {
			return nil, getErr
		}
		// Check if we already created it
		done, matchErr := Match(ds, existedHistory)
		if matchErr != nil {
			return nil, matchErr
		}
		if done {
			return existedHistory, nil
		}

		// Handle name collisions between different history
		// Get the latest DaemonSet from the API server to make sure collision count is only increased when necessary
		currDS, getErr := dsc.kubeClient.AppsV1().DaemonSets(ds.Namespace).Get(ctx, ds.Name, metav1.GetOptions{})
		if getErr != nil {
			return nil, getErr
		}
		// If the collision count used to compute hash was in fact stale, there's no need to bump collision count; retry again
		if !reflect.DeepEqual(currDS.Status.CollisionCount, ds.Status.CollisionCount) {
			return nil, fmt.Errorf("found a stale collision count (%d, expected %d) of DaemonSet %q while processing; will retry until it is updated", ds.Status.CollisionCount, currDS.Status.CollisionCount, ds.Name)
		}
		if currDS.Status.CollisionCount == nil {
			currDS.Status.CollisionCount = new(int32)
		}
		*currDS.Status.CollisionCount++
		_, updateErr := dsc.kubeClient.AppsV1().DaemonSets(ds.Namespace).UpdateStatus(ctx, currDS, metav1.UpdateOptions{})
		if updateErr != nil {
			return nil, updateErr
		}
		logger.V(2).Info("Found a hash collision for DaemonSet - bumping collisionCount to resolve it", "daemonset", klog.KObj(ds), "collisionCount", *currDS.Status.CollisionCount)
		return nil, outerErr
	}
	return history, err
}

func (dsc *DaemonSetsController) updatedDesiredNodeCounts(ctx context.Context, ds *apps.DaemonSet, nodeList []*v1.Node, nodeToDaemonPods map[string][]*v1.Pod) (int, int, int, error) {
	var desiredNumberScheduled, currentNumberScheduled, updatedNumberScheduled int

	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		if shouldRun {
			desiredNumberScheduled++
		}

		daemonPods, exists := nodeToDaemonPods[node.Name]
		if !exists {
			continue
		}

		// Count pods that are not being deleted
		for _, pod := range daemonPods {
			if pod.DeletionTimestamp != nil {
				continue
			}
			currentNumberScheduled++
			break // Only count one pod per node
		}
	}

	return desiredNumberScheduled, currentNumberScheduled, updatedNumberScheduled, nil
}

type historiesByRevision []*apps.ControllerRevision

func (h historiesByRevision) Len() int      { return len(h) }
func (h historiesByRevision) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h historiesByRevision) Less(i, j int) bool {
	return h[i].Revision < h[j].Revision
}
