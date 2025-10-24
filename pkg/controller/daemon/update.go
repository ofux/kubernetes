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
	nodeToDaemonPods, err := dsc.getNodesToDaemonPods(ctx, ds, false)
	if err != nil {
		return fmt.Errorf("couldn't get node to daemon pod mapping for daemon set %q: %v", ds.Name, err)
	}

	// Get template generation for backward compatibility
	generation, err := util.GetTemplateGeneration(ds)
	if err != nil {
		generation = nil
	}

	// Count desired nodes (nodes where shouldRun=true)
	var desiredNumberScheduled int
	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		if shouldRun {
			desiredNumberScheduled++
		}
	}

	// Calculate maxSurge and maxUnavailable
	maxSurge, err := util.SurgeCount(ds, desiredNumberScheduled)
	if err != nil {
		return fmt.Errorf("invalid maxSurge value for DaemonSet %s: %v", ds.Name, err)
	}

	maxUnavailable, err := util.UnavailableCount(ds, desiredNumberScheduled)
	if err != nil {
		return fmt.Errorf("invalid maxUnavailable value for DaemonSet %s: %v", ds.Name, err)
	}

	// Default fallback: when both are 0 and we have nodes to schedule, use maxUnavailable=1
	if maxSurge == 0 && maxUnavailable == 0 && desiredNumberScheduled > 0 {
		maxUnavailable = 1
	}

	// Choose strategy based on maxSurge
	if maxSurge > 0 {
		return dsc.rollingUpdateSurge(ctx, ds, nodeList, hash, nodeToDaemonPods, maxSurge, desiredNumberScheduled, generation)
	}
	return dsc.rollingUpdateNoSurge(ctx, ds, nodeList, hash, nodeToDaemonPods, maxUnavailable, desiredNumberScheduled, generation)
}

func (dsc *DaemonSetsController) rollingUpdateNoSurge(ctx context.Context, ds *apps.DaemonSet, nodeList []*v1.Node, hash string, nodeToDaemonPods map[string][]*v1.Pod, maxUnavailable int, desiredNumberScheduled int, generation *int64) error {
	logger := klog.FromContext(ctx)

	// Count unavailability according to no-surge strategy
	var numUnavailable int

	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		daemonPods, exists := nodeToDaemonPods[node.Name]

		newPod, oldPod, _ := findUpdatedPodsOnNode(ds, daemonPods, hash)

		// Count unavailability
		switch {
		case newPod != nil && oldPod != nil:
			// Node with both old and new pods - count as unavailable
			numUnavailable++
		case newPod != nil && oldPod == nil:
			// Node with only new pod - check if it's available
			if !podutil.IsPodAvailable(newPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
				numUnavailable++
			}
		case newPod == nil && oldPod == nil && shouldRun:
			// Node with neither pod but should run - count as unavailable
			numUnavailable++
		case exists && len(daemonPods) > 1:
			// Node with excess pods (multiple old or multiple new)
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

	// Select old pods for deletion
	var podsToDelete []string

	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		daemonPods, exists := nodeToDaemonPods[node.Name]

		if !exists || len(daemonPods) == 0 {
			continue
		}

		newPod, oldPod, _ := findUpdatedPodsOnNode(ds, daemonPods, hash)

		// Skip nodes with excess pods (let manage loop handle)
		if len(daemonPods) > 1 {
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
		}

		// Skip nodes with both old and new pods (let manage loop handle)
		if newPod != nil && oldPod != nil {
			continue
		}

		// Only process old pods
		if oldPod == nil {
			continue
		}

		// Always delete unavailable old pods
		if !podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: dsc.failedPodsBackoff.Clock.Now()}) {
			podsToDelete = append(podsToDelete, oldPod.Name)
			continue
		}

		// For sunsetted nodes (shouldRun=false), delete available old pods respecting maxUnavailable
		if !shouldRun {
			if numUnavailable+len(podsToDelete) < maxUnavailable {
				podsToDelete = append(podsToDelete, oldPod.Name)
			}
			continue
		}

		// For regular nodes, delete available old pods until we reach maxUnavailable
		if numUnavailable+len(podsToDelete) < maxUnavailable {
			podsToDelete = append(podsToDelete, oldPod.Name)
		}
	}

	// Delete selected pods
	if len(podsToDelete) > 0 {
		logger.V(4).Info("Deleting pods in no-surge mode", "daemonset", klog.KObj(ds), "count", len(podsToDelete))
		return dsc.syncNodes(ctx, ds, podsToDelete, nil, hash)
	}

	return nil
}

func (dsc *DaemonSetsController) rollingUpdateSurge(ctx context.Context, ds *apps.DaemonSet, nodeList []*v1.Node, hash string, nodeToDaemonPods map[string][]*v1.Pod, maxSurge int, desiredNumberScheduled int, generation *int64) error {
	logger := klog.FromContext(ctx)
	now := dsc.failedPodsBackoff.Clock.Now()

	// Count surge and availability
	var numSurge, numAvailable int

	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		daemonPods, exists := nodeToDaemonPods[node.Name]

		if !exists || len(daemonPods) == 0 {
			continue
		}

		newPod, oldPod, _ := findUpdatedPodsOnNode(ds, daemonPods, hash)

		// Count surge
		if newPod != nil && oldPod != nil {
			// Node with both pods - new pod is surging if unavailable
			if !podutil.IsPodAvailable(newPod, ds.Spec.MinReadySeconds, metav1.Time{Time: now}) {
				numSurge++
			}
		}

		// Check for excess pods
		if len(daemonPods) > 1 {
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
		}

		// Count availability - old pods everywhere, new pods only on nodes without old pods
		if oldPod != nil {
			if podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: now}) {
				numAvailable++
			}
		} else if newPod != nil && shouldRun {
			// New pod on node without old pod
			if podutil.IsPodAvailable(newPod, ds.Spec.MinReadySeconds, metav1.Time{Time: now}) {
				numAvailable++
			}
		}
	}

	// Create new pods
	var nodesToCreatePods []string
	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		if !shouldRun {
			continue
		}

		daemonPods := nodeToDaemonPods[node.Name]
		newPod, oldPod, _ := findUpdatedPodsOnNode(ds, daemonPods, hash)

		// Skip if new pod already exists
		if newPod != nil {
			continue
		}

		// Skip if no old pod exists (manage loop will handle)
		if oldPod == nil {
			continue
		}

		// Always create new pod if old pod is unavailable
		if !podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: now}) {
			nodesToCreatePods = append(nodesToCreatePods, node.Name)
			continue
		}

		// Create new pod if we haven't reached maxSurge
		if numSurge+len(nodesToCreatePods) < maxSurge {
			nodesToCreatePods = append(nodesToCreatePods, node.Name)
		}
	}

	// Delete old pods
	var podsToDelete []string
	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		daemonPods, exists := nodeToDaemonPods[node.Name]

		if !exists || len(daemonPods) == 0 {
			continue
		}

		newPod, oldPod, _ := findUpdatedPodsOnNode(ds, daemonPods, hash)

		// Skip if no old pod
		if oldPod == nil {
			continue
		}

		// For sunsetted nodes (shouldRun=false)
		if !shouldRun {
			// Delete immediately if unavailable
			if !podutil.IsPodAvailable(oldPod, ds.Spec.MinReadySeconds, metav1.Time{Time: now}) {
				podsToDelete = append(podsToDelete, oldPod.Name)
				continue
			}

			// Delete if we have excess availability
			if numAvailable > desiredNumberScheduled {
				podsToDelete = append(podsToDelete, oldPod.Name)
				numAvailable-- // Adjust for next iteration
				continue
			}
			continue
		}

		// For regular nodes, delete old pod when new pod becomes available
		if newPod != nil && podutil.IsPodAvailable(newPod, ds.Spec.MinReadySeconds, metav1.Time{Time: now}) {
			podsToDelete = append(podsToDelete, oldPod.Name)
		}
	}

	// Sync pods (create and delete)
	if len(nodesToCreatePods) > 0 || len(podsToDelete) > 0 {
		logger.V(4).Info("Rolling update surge mode", "daemonset", klog.KObj(ds), "creating", len(nodesToCreatePods), "deleting", len(podsToDelete))
		return dsc.syncNodes(ctx, ds, podsToDelete, nodesToCreatePods, hash)
	}

	return nil
}

func findUpdatedPodsOnNode(ds *apps.DaemonSet, podsOnNode []*v1.Pod, hash string) (newPod, oldPod *v1.Pod, ok bool) {
	// Get the template generation for backward compatibility
	generation, err := util.GetTemplateGeneration(ds)
	if err != nil {
		generation = nil
	}

	// Find new and old pods on this node (excluding deleted pods)
	for _, pod := range podsOnNode {
		if pod.DeletionTimestamp != nil {
			continue
		}

		if util.IsPodUpdated(pod, hash, generation) {
			newPod = pod
		} else {
			oldPod = pod
		}
	}

	// Return true if we found at least one pod (new or old)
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

func (dsc *DaemonSetsController) updatedDesiredNodeCounts(ctx context.Context, ds *apps.DaemonSet, nodeList []*v1.Node, nodeToDaemonPods map[string][]*v1.Pod, hash string) (int, int, int, error) {
	var desiredNumberScheduled, currentNumberScheduled, updatedNumberScheduled int

	// Get the template generation for backward compatibility
	generation, err := util.GetTemplateGeneration(ds)
	if err != nil {
		generation = nil
	}

	for _, node := range nodeList {
		shouldRun, _ := NodeShouldRunDaemonPod(node, ds)
		if !shouldRun {
			continue
		}

		desiredNumberScheduled++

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

			if util.IsPodUpdated(pod, hash, generation) {
				updatedNumberScheduled++
			}

			// Only count the oldest pod per node
			break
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
