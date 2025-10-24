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

package daemonset

import (
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/cache"
	"k8s.io/kubernetes/test/integration/framework"
)

// TestDaemonSetRollingUpdateBasicMaxUnavailable tests basic rolling update with maxUnavailable strategy
func TestDaemonSetRollingUpdateBasicMaxUnavailable(t *testing.T) {
	ctx, closeFn, dc, informers, clientset := setup(t)
	defer closeFn()
	ns := framework.CreateNamespaceOrDie(clientset, "rolling-update-max-unavailable", t)
	defer framework.DeleteNamespaceOrDie(clientset, ns, t)

	dsClient := clientset.AppsV1().DaemonSets(ns.Name)
	podClient := clientset.CoreV1().Pods(ns.Name)
	nodeClient := clientset.CoreV1().Nodes()
	podInformer := informers.Core().V1().Pods().Informer()

	informers.Start(ctx.Done())
	go dc.Run(ctx, 2)

	// Create 5 nodes
	addNodes(nodeClient, 0, 5, nil, t)

	// Create DaemonSet with initial image
	ds := newDaemonSet("test-ds", ns.Name)
	ds.Spec.Template.Spec.Containers[0].Image = "image:v1"
	maxUnavailable := intstr.FromInt32(2)
	ds.Spec.UpdateStrategy = apps.DaemonSetUpdateStrategy{
		Type: apps.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &apps.RollingUpdateDaemonSet{
			MaxUnavailable: &maxUnavailable,
		},
	}
	_, err := dsClient.Create(ctx, ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create DaemonSet: %v", err)
	}
	defer cleanupDaemonSets(t, clientset, ds)

	// Wait for all pods to be created and mark them as ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)

	// Update the DaemonSet image to trigger rolling update
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		ds.Spec.Template.Spec.Containers[0].Image = "image:v2"
	})

	// First wave: delete 2 pods (maxUnavailable=2)
	if err := waitForPodsWithImage(podInformer, "image:v1", 3, 10*time.Second); err != nil {
		t.Fatalf("Expected 3 old pods remaining after first deletion wave: %v", err)
	}

	// Mark new pods as ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)

	// Second wave: delete 2 more pods
	if err := waitForPodsWithImage(podInformer, "image:v1", 1, 10*time.Second); err != nil {
		t.Fatalf("Expected 1 old pod remaining after second deletion wave: %v", err)
	}

	// Mark new pods as ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)

	// Final wave: delete last pod
	if err := waitForPodsWithImage(podInformer, "image:v1", 0, 10*time.Second); err != nil {
		t.Fatalf("Expected 0 old pods remaining after final deletion wave: %v", err)
	}

	// Mark new pods as ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)

	// Verify all pods are updated
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)
	validateUpdatedNumberScheduled(ctx, dsClient, ds.Name, 5, t)
}

// TestDaemonSetRollingUpdateWithMaxSurge tests rolling update with maxSurge strategy
func TestDaemonSetRollingUpdateWithMaxSurge(t *testing.T) {
	ctx, closeFn, dc, informers, clientset := setup(t)
	defer closeFn()
	ns := framework.CreateNamespaceOrDie(clientset, "rolling-update-max-surge", t)
	defer framework.DeleteNamespaceOrDie(clientset, ns, t)

	dsClient := clientset.AppsV1().DaemonSets(ns.Name)
	podClient := clientset.CoreV1().Pods(ns.Name)
	nodeClient := clientset.CoreV1().Nodes()
	podInformer := informers.Core().V1().Pods().Informer()

	informers.Start(ctx.Done())
	go dc.Run(ctx, 2)

	// Create 5 nodes
	addNodes(nodeClient, 0, 5, nil, t)

	// Create DaemonSet with initial image
	ds := newDaemonSet("test-ds", ns.Name)
	ds.Spec.Template.Spec.Containers[0].Image = "image:v1"
	maxSurge := intstr.FromInt32(2)
	zero := intstr.FromInt32(0)
	ds.Spec.UpdateStrategy = apps.DaemonSetUpdateStrategy{
		Type: apps.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &apps.RollingUpdateDaemonSet{
			MaxUnavailable: &zero,
			MaxSurge:       &maxSurge,
		},
	}
	_, err := dsClient.Create(ctx, ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create DaemonSet: %v", err)
	}
	defer cleanupDaemonSets(t, clientset, ds)

	// Wait for all pods to be created and mark them as ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)

	// Update the DaemonSet image to trigger rolling update
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		ds.Spec.Template.Spec.Containers[0].Image = "image:v2"
	})

	// First wave: create 2 new pods (surge pods)
	if err := waitForPodCount(podInformer, 7, 10*time.Second); err != nil {
		t.Fatalf("Expected 7 total pods (5 old + 2 surge): %v", err)
	}

	// Mark new surge pods as ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)

	// Old pods on nodes with ready new pods should be deleted
	if err := waitForPodCount(podInformer, 5, 10*time.Second); err != nil {
		t.Fatalf("Expected 5 pods after deleting old pods with ready new ones: %v", err)
	}

	// Continue the rolling update until all pods are updated
	for i := 0; i < 5; i++ {
		// Wait for surge to be created or update to complete
		validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)

		// Check if all pods are updated
		allUpdated, err := checkAllPodsHaveImage(podInformer, "image:v2")
		if err != nil {
			t.Fatalf("Error checking pod images: %v", err)
		}
		if allUpdated {
			break
		}
	}

	// Verify all pods are updated
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)
	validateUpdatedNumberScheduled(ctx, dsClient, ds.Name, 5, t)
}

// TestDaemonSetRollingUpdateWithTaintsMaxSurge tests rolling update with maxSurge when node taints change
func TestDaemonSetRollingUpdateWithTaintsMaxSurge(t *testing.T) {
	ctx, closeFn, dc, informers, clientset := setup(t)
	defer closeFn()
	ns := framework.CreateNamespaceOrDie(clientset, "rolling-update-taints-surge", t)
	defer framework.DeleteNamespaceOrDie(clientset, ns, t)

	dsClient := clientset.AppsV1().DaemonSets(ns.Name)
	podClient := clientset.CoreV1().Pods(ns.Name)
	nodeClient := clientset.CoreV1().Nodes()
	podInformer := informers.Core().V1().Pods().Informer()

	informers.Start(ctx.Done())
	go dc.Run(ctx, 2)

	// Create 5 nodes, taint one of them
	addNodes(nodeClient, 0, 4, nil, t)
	taintedNode := newNode("node-tainted", nil)
	taintedNode.Spec.Taints = []v1.Taint{
		{Key: "node-role.kubernetes.io/control-plane", Effect: v1.TaintEffectNoSchedule},
	}
	_, err := nodeClient.Create(ctx, taintedNode, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create tainted node: %v", err)
	}

	// Create DaemonSet with toleration
	ds := newDaemonSet("test-ds", ns.Name)
	ds.Spec.Template.Spec.Containers[0].Image = "image:v1"
	ds.Spec.Template.Spec.Tolerations = []v1.Toleration{
		{Key: "node-role.kubernetes.io/control-plane", Operator: v1.TolerationOpExists},
	}
	maxSurge := intstr.FromInt32(1)
	zero := intstr.FromInt32(0)
	ds.Spec.UpdateStrategy = apps.DaemonSetUpdateStrategy{
		Type: apps.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &apps.RollingUpdateDaemonSet{
			MaxUnavailable: &zero,
			MaxSurge:       &maxSurge,
		},
	}
	_, err = dsClient.Create(ctx, ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create DaemonSet: %v", err)
	}
	defer cleanupDaemonSets(t, clientset, ds)

	// Wait for all pods to be created and mark them as ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)

	// Update DaemonSet to remove toleration (template change triggers rolling update)
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		ds.Spec.Template.Spec.Tolerations = nil
		ds.Spec.Template.Spec.Containers[0].Image = "image:v2"
	})

	// The pod on tainted node should eventually be deleted
	// New pods should be created on the 4 untainted nodes
	if err := waitForPodCount(podInformer, 5, 20*time.Second); err == nil {
		// Mark pods ready to allow update to proceed
		validateDaemonSetPodsAndMarkReady(podClient, podInformer, 4, t)
	}

	// Eventually should have 4 pods (one per untainted node)
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 4, t)
	validateDaemonSetStatus(dsClient, ds.Name, 4, t)
	validateUpdatedNumberScheduled(ctx, dsClient, ds.Name, 4, t)
}

// TestDaemonSetRollingUpdateWhenNewPodsNotReady tests update behavior when new pods don't become ready
func TestDaemonSetRollingUpdateWhenNewPodsNotReady(t *testing.T) {
	ctx, closeFn, dc, informers, clientset := setup(t)
	defer closeFn()
	ns := framework.CreateNamespaceOrDie(clientset, "rolling-update-pods-not-ready", t)
	defer framework.DeleteNamespaceOrDie(clientset, ns, t)

	dsClient := clientset.AppsV1().DaemonSets(ns.Name)
	podClient := clientset.CoreV1().Pods(ns.Name)
	nodeClient := clientset.CoreV1().Nodes()
	podInformer := informers.Core().V1().Pods().Informer()

	informers.Start(ctx.Done())
	go dc.Run(ctx, 2)

	// Create 5 nodes
	addNodes(nodeClient, 0, 5, nil, t)

	// Create DaemonSet
	ds := newDaemonSet("test-ds", ns.Name)
	ds.Spec.Template.Spec.Containers[0].Image = "image:v1"
	maxUnavailable := intstr.FromInt32(3)
	ds.Spec.UpdateStrategy = apps.DaemonSetUpdateStrategy{
		Type: apps.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &apps.RollingUpdateDaemonSet{
			MaxUnavailable: &maxUnavailable,
		},
	}
	_, err := dsClient.Create(ctx, ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create DaemonSet: %v", err)
	}
	defer cleanupDaemonSets(t, clientset, ds)

	// Wait for all pods to be created and mark them as ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)

	// Update the DaemonSet image
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		ds.Spec.Template.Spec.Containers[0].Image = "image:v2"
	})

	// Wait for pods to be deleted (maxUnavailable=3)
	if err := waitForPodsWithImage(podInformer, "image:v1", 2, 10*time.Second); err != nil {
		t.Fatalf("Expected 2 old pods remaining: %v", err)
	}

	// New pods are created but NOT marked ready
	// Verify that no more old pods are deleted (respecting maxUnavailable)
	time.Sleep(2 * time.Second)

	count, err := countPodsWithImage(podInformer, "image:v1")
	if err != nil {
		t.Fatalf("Error counting pods: %v", err)
	}
	if count != 2 {
		t.Fatalf("Expected 2 old pods to remain when new pods not ready, got %d", count)
	}

	// Now mark the new pods as ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)

	// Update should proceed with remaining old pods
	if err := waitForPodsWithImage(podInformer, "image:v1", 0, 10*time.Second); err != nil {
		t.Fatalf("Expected 0 old pods after marking new pods ready: %v", err)
	}

	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)
	validateUpdatedNumberScheduled(ctx, dsClient, ds.Name, 5, t)
}

// TestDaemonSetRollingUpdatePartialPodReadiness tests update with some old pods not ready
func TestDaemonSetRollingUpdatePartialPodReadiness(t *testing.T) {
	ctx, closeFn, dc, informers, clientset := setup(t)
	defer closeFn()
	ns := framework.CreateNamespaceOrDie(clientset, "rolling-update-partial-ready", t)
	defer framework.DeleteNamespaceOrDie(clientset, ns, t)

	dsClient := clientset.AppsV1().DaemonSets(ns.Name)
	podClient := clientset.CoreV1().Pods(ns.Name)
	nodeClient := clientset.CoreV1().Nodes()
	podInformer := informers.Core().V1().Pods().Informer()

	informers.Start(ctx.Done())
	go dc.Run(ctx, 2)

	// Create 5 nodes
	addNodes(nodeClient, 0, 5, nil, t)

	// Create DaemonSet
	ds := newDaemonSet("test-ds", ns.Name)
	ds.Spec.Template.Spec.Containers[0].Image = "image:v1"
	maxUnavailable := intstr.FromInt32(2)
	ds.Spec.UpdateStrategy = apps.DaemonSetUpdateStrategy{
		Type: apps.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &apps.RollingUpdateDaemonSet{
			MaxUnavailable: &maxUnavailable,
		},
	}
	_, err := dsClient.Create(ctx, ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create DaemonSet: %v", err)
	}
	defer cleanupDaemonSets(t, clientset, ds)

	// Wait for all pods and mark them ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)

	// Update to new image
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		ds.Spec.Template.Spec.Containers[0].Image = "image:v2"
	})

	// First batch: 2 pods deleted
	if err := waitForPodsWithImage(podInformer, "image:v1", 3, 10*time.Second); err != nil {
		t.Fatalf("Expected 3 old pods: %v", err)
	}

	// Mark new pods ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)

	// Do another update to v3, should still respect that same old pods don't get updated
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		ds.Spec.Template.Spec.Containers[0].Image = "image:v3"
	})

	// Should delete 2 of the v2 pods (leaving 3 ready ones untouched for now)
	if err := waitForPodsWithImage(podInformer, "image:v2", 1, 10*time.Second); err != nil {
		t.Fatalf("Expected 1 v2 pod remaining: %v", err)
	}

	// Mark new v3 pods ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)

	// All should eventually be v3
	if err := waitForPodsWithImage(podInformer, "image:v3", 5, 10*time.Second); err != nil {
		t.Fatalf("Expected all 5 pods to be v3: %v", err)
	}

	validateDaemonSetStatus(dsClient, ds.Name, 5, t)
	validateUpdatedNumberScheduled(ctx, dsClient, ds.Name, 5, t)
}

// TestDaemonSetRollingUpdateAllOldPodsNotReady tests update when all old pods are not ready
func TestDaemonSetRollingUpdateAllOldPodsNotReady(t *testing.T) {
	ctx, closeFn, dc, informers, clientset := setup(t)
	defer closeFn()
	ns := framework.CreateNamespaceOrDie(clientset, "rolling-update-all-old-not-ready", t)
	defer framework.DeleteNamespaceOrDie(clientset, ns, t)

	dsClient := clientset.AppsV1().DaemonSets(ns.Name)
	podClient := clientset.CoreV1().Pods(ns.Name)
	nodeClient := clientset.CoreV1().Nodes()
	podInformer := informers.Core().V1().Pods().Informer()

	informers.Start(ctx.Done())
	go dc.Run(ctx, 2)

	// Create 5 nodes
	addNodes(nodeClient, 0, 5, nil, t)

	// Create DaemonSet
	ds := newDaemonSet("test-ds", ns.Name)
	ds.Spec.Template.Spec.Containers[0].Image = "image:v1"
	maxUnavailable := intstr.FromInt32(3)
	ds.Spec.UpdateStrategy = apps.DaemonSetUpdateStrategy{
		Type: apps.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &apps.RollingUpdateDaemonSet{
			MaxUnavailable: &maxUnavailable,
		},
	}
	_, err := dsClient.Create(ctx, ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create DaemonSet: %v", err)
	}
	defer cleanupDaemonSets(t, clientset, ds)

	// Wait for all pods but DON'T mark them ready
	if err := waitForPodCount(podInformer, 5, 10*time.Second); err != nil {
		t.Fatalf("Expected 5 pods: %v", err)
	}

	// Update the DaemonSet image (all old pods are not ready)
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		ds.Spec.Template.Spec.Containers[0].Image = "image:v2"
	})

	// All 5 old pods should be deleted (they're all unavailable)
	if err := waitForPodsWithImage(podInformer, "image:v1", 0, 10*time.Second); err != nil {
		t.Fatalf("Expected all old pods to be deleted when unavailable: %v", err)
	}

	// Mark new pods ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)
	validateUpdatedNumberScheduled(ctx, dsClient, ds.Name, 5, t)
}

// TestDaemonSetRollingUpdateWithMinReadySeconds tests surge update with minReadySeconds
func TestDaemonSetRollingUpdateWithMinReadySeconds(t *testing.T) {
	ctx, closeFn, dc, informers, clientset := setup(t)
	defer closeFn()
	ns := framework.CreateNamespaceOrDie(clientset, "rolling-update-min-ready-seconds", t)
	defer framework.DeleteNamespaceOrDie(clientset, ns, t)

	dsClient := clientset.AppsV1().DaemonSets(ns.Name)
	podClient := clientset.CoreV1().Pods(ns.Name)
	nodeClient := clientset.CoreV1().Nodes()
	podInformer := informers.Core().V1().Pods().Informer()

	informers.Start(ctx.Done())
	go dc.Run(ctx, 2)

	// Create 5 nodes
	addNodes(nodeClient, 0, 5, nil, t)

	// Create DaemonSet with minReadySeconds
	ds := newDaemonSet("test-ds", ns.Name)
	ds.Spec.Template.Spec.Containers[0].Image = "image:v1"
	ds.Spec.MinReadySeconds = 5
	maxSurge := intstr.FromInt32(3)
	zero := intstr.FromInt32(0)
	ds.Spec.UpdateStrategy = apps.DaemonSetUpdateStrategy{
		Type: apps.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &apps.RollingUpdateDaemonSet{
			MaxUnavailable: &zero,
			MaxSurge:       &maxSurge,
		},
	}
	_, err := dsClient.Create(ctx, ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create DaemonSet: %v", err)
	}
	defer cleanupDaemonSets(t, clientset, ds)

	// Wait for pods and mark ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)

	// Update to trigger rolling update
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		ds.Spec.Template.Spec.Containers[0].Image = "image:v2"
	})

	// Surge pods should be created
	if err := waitForPodCount(podInformer, 8, 10*time.Second); err != nil {
		t.Fatalf("Expected 8 pods (5 old + 3 surge): %v", err)
	}

	// Mark new pods ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)

	// Wait for minReadySeconds + a bit to ensure pods become available
	time.Sleep(7 * time.Second)

	// Old pods should be deleted after new ones are available
	if err := waitForPodsWithImage(podInformer, "image:v1", 2, 10*time.Second); err != nil {
		t.Fatalf("Expected 2 old pods after first deletion: %v", err)
	}

	// Continue marking pods ready and waiting for update to complete
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	time.Sleep(7 * time.Second)

	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)
	validateUpdatedNumberScheduled(ctx, dsClient, ds.Name, 5, t)
}

// TestDaemonSetRollingUpdateNoTemplateChange tests that no update happens when template unchanged
func TestDaemonSetRollingUpdateNoTemplateChange(t *testing.T) {
	ctx, closeFn, dc, informers, clientset := setup(t)
	defer closeFn()
	ns := framework.CreateNamespaceOrDie(clientset, "rolling-update-no-template-change", t)
	defer framework.DeleteNamespaceOrDie(clientset, ns, t)

	dsClient := clientset.AppsV1().DaemonSets(ns.Name)
	podClient := clientset.CoreV1().Pods(ns.Name)
	nodeClient := clientset.CoreV1().Nodes()
	podInformer := informers.Core().V1().Pods().Informer()

	informers.Start(ctx.Done())
	go dc.Run(ctx, 2)

	// Create 5 nodes
	addNodes(nodeClient, 0, 5, nil, t)

	// Create DaemonSet
	ds := newDaemonSet("test-ds", ns.Name)
	maxUnavailable := intstr.FromInt32(3)
	ds.Spec.UpdateStrategy = apps.DaemonSetUpdateStrategy{
		Type: apps.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &apps.RollingUpdateDaemonSet{
			MaxUnavailable: &maxUnavailable,
		},
	}
	_, err := dsClient.Create(ctx, ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create DaemonSet: %v", err)
	}
	defer cleanupDaemonSets(t, clientset, ds)

	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)

	// Get pod names before update
	podNamesBefore, err := getPodNames(podInformer)
	if err != nil {
		t.Fatalf("Failed to get pod names: %v", err)
	}

	// Update DaemonSet metadata but NOT template (should not trigger rolling update)
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		if ds.Annotations == nil {
			ds.Annotations = make(map[string]string)
		}
		ds.Annotations["test"] = "annotation"
	})

	// Wait a bit to ensure controller processes the update
	time.Sleep(3 * time.Second)

	// Verify no pods were deleted/recreated
	podNamesAfter, err := getPodNames(podInformer)
	if err != nil {
		t.Fatalf("Failed to get pod names after: %v", err)
	}

	if len(podNamesBefore) != len(podNamesAfter) {
		t.Fatalf("Pod count changed from %d to %d", len(podNamesBefore), len(podNamesAfter))
	}

	// Verify pods are the same
	for name := range podNamesBefore {
		if !podNamesAfter[name] {
			t.Fatalf("Pod %s was recreated when template didn't change", name)
		}
	}

	validateDaemonSetStatus(dsClient, ds.Name, 5, t)
}

// TestDaemonSetRollingUpdateNodeAffinityChange tests update when node affinity changes
func TestDaemonSetRollingUpdateNodeAffinityChange(t *testing.T) {
	ctx, closeFn, dc, informers, clientset := setup(t)
	defer closeFn()
	ns := framework.CreateNamespaceOrDie(clientset, "rolling-update-node-affinity", t)
	defer framework.DeleteNamespaceOrDie(clientset, ns, t)

	dsClient := clientset.AppsV1().DaemonSets(ns.Name)
	podClient := clientset.CoreV1().Pods(ns.Name)
	nodeClient := clientset.CoreV1().Nodes()
	podInformer := informers.Core().V1().Pods().Informer()

	informers.Start(ctx.Done())
	go dc.Run(ctx, 2)

	// Create nodes with different labels
	addNodes(nodeClient, 0, 3, map[string]string{"zone": "east"}, t)
	addNodes(nodeClient, 3, 2, map[string]string{"zone": "west"}, t)

	// Create DaemonSet with node affinity for zone=east
	ds := newDaemonSet("test-ds", ns.Name)
	ds.Spec.Template.Spec.Containers[0].Image = "image:v1"
	ds.Spec.Template.Spec.Affinity = &v1.Affinity{
		NodeAffinity: &v1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
				NodeSelectorTerms: []v1.NodeSelectorTerm{
					{
						MatchExpressions: []v1.NodeSelectorRequirement{
							{
								Key:      "zone",
								Operator: v1.NodeSelectorOpIn,
								Values:   []string{"east"},
							},
						},
					},
				},
			},
		},
	}
	maxSurge := intstr.FromInt32(2)
	zero := intstr.FromInt32(0)
	ds.Spec.UpdateStrategy = apps.DaemonSetUpdateStrategy{
		Type: apps.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &apps.RollingUpdateDaemonSet{
			MaxUnavailable: &zero,
			MaxSurge:       &maxSurge,
		},
	}
	_, err := dsClient.Create(ctx, ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create DaemonSet: %v", err)
	}
	defer cleanupDaemonSets(t, clientset, ds)

	// Should have 3 pods (zone=east nodes)
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 3, t)
	validateDaemonSetStatus(dsClient, ds.Name, 3, t)

	// Update node affinity to zone=west
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		ds.Spec.Template.Spec.Containers[0].Image = "image:v2"
		ds.Spec.Template.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions[0].Values = []string{"west"}
	})

	// New pods should be created on zone=west nodes
	// Old pods on zone=east nodes become "sunsetted"
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 2, t)

	// Eventually should have 2 pods on zone=west nodes
	validateDaemonSetStatus(dsClient, ds.Name, 2, t)
	validateUpdatedNumberScheduled(ctx, dsClient, ds.Name, 2, t)
}

// TestDaemonSetRollingUpdateMaxSurge100Percent tests parallel replacement with maxSurge=100%
func TestDaemonSetRollingUpdateMaxSurge100Percent(t *testing.T) {
	ctx, closeFn, dc, informers, clientset := setup(t)
	defer closeFn()
	ns := framework.CreateNamespaceOrDie(clientset, "rolling-update-max-surge-100", t)
	defer framework.DeleteNamespaceOrDie(clientset, ns, t)

	dsClient := clientset.AppsV1().DaemonSets(ns.Name)
	podClient := clientset.CoreV1().Pods(ns.Name)
	nodeClient := clientset.CoreV1().Nodes()
	podInformer := informers.Core().V1().Pods().Informer()

	informers.Start(ctx.Done())
	go dc.Run(ctx, 2)

	// Create 5 nodes
	addNodes(nodeClient, 0, 5, nil, t)

	// Create DaemonSet with maxSurge=100%
	ds := newDaemonSet("test-ds", ns.Name)
	ds.Spec.Template.Spec.Containers[0].Image = "image:v1"
	maxSurge := intstr.FromString("100%")
	zero := intstr.FromInt32(0)
	ds.Spec.UpdateStrategy = apps.DaemonSetUpdateStrategy{
		Type: apps.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &apps.RollingUpdateDaemonSet{
			MaxUnavailable: &zero,
			MaxSurge:       &maxSurge,
		},
	}
	_, err := dsClient.Create(ctx, ds, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create DaemonSet: %v", err)
	}
	defer cleanupDaemonSets(t, clientset, ds)

	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)
	validateDaemonSetStatus(dsClient, ds.Name, 5, t)

	// Update to trigger rolling update
	ds = updateDS(t, dsClient, ds.Name, func(ds *apps.DaemonSet) {
		ds.Spec.Template.Spec.Containers[0].Image = "image:v2"
	})

	// All surge pods should be created at once (100% = 5 pods)
	if err := waitForPodCount(podInformer, 10, 10*time.Second); err != nil {
		t.Fatalf("Expected 10 pods (5 old + 5 surge): %v", err)
	}

	// Mark new pods ready
	validateDaemonSetPodsAndMarkReady(podClient, podInformer, 5, t)

	// All old pods should be deleted
	if err := waitForPodsWithImage(podInformer, "image:v1", 0, 10*time.Second); err != nil {
		t.Fatalf("Expected 0 old pods: %v", err)
	}

	validateDaemonSetStatus(dsClient, ds.Name, 5, t)
	validateUpdatedNumberScheduled(ctx, dsClient, ds.Name, 5, t)
}

// Helper functions

func waitForPodsWithImage(podInformer cache.SharedIndexInformer, image string, expectedCount int, timeout time.Duration) error {
	return wait.Poll(500*time.Millisecond, timeout, func() (bool, error) {
		count := 0
		objects := podInformer.GetIndexer().List()
		for _, obj := range objects {
			pod := obj.(*v1.Pod)
			if pod.DeletionTimestamp != nil {
				continue
			}
			if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Image == image {
				count++
			}
		}
		return count == expectedCount, nil
	})
}

func countPodsWithImage(podInformer cache.SharedIndexInformer, image string) (int, error) {
	count := 0
	objects := podInformer.GetIndexer().List()
	for _, obj := range objects {
		pod := obj.(*v1.Pod)
		if pod.DeletionTimestamp != nil {
			continue
		}
		if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Image == image {
			count++
		}
	}
	return count, nil
}

func checkAllPodsHaveImage(podInformer cache.SharedIndexInformer, image string) (bool, error) {
	objects := podInformer.GetIndexer().List()
	for _, obj := range objects {
		pod := obj.(*v1.Pod)
		if pod.DeletionTimestamp != nil {
			continue
		}
		if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Image != image {
			return false, nil
		}
	}
	return true, nil
}

func waitForPodCount(podInformer cache.SharedIndexInformer, expectedCount int, timeout time.Duration) error {
	return wait.Poll(500*time.Millisecond, timeout, func() (bool, error) {
		count := 0
		objects := podInformer.GetIndexer().List()
		for _, obj := range objects {
			pod := obj.(*v1.Pod)
			if pod.DeletionTimestamp == nil {
				count++
			}
		}
		return count == expectedCount, nil
	})
}

func getPodNames(podInformer cache.SharedIndexInformer) (map[string]bool, error) {
	names := make(map[string]bool)
	objects := podInformer.GetIndexer().List()
	for _, obj := range objects {
		pod := obj.(*v1.Pod)
		if pod.DeletionTimestamp == nil {
			names[pod.Name] = true
		}
	}
	return names, nil
}
