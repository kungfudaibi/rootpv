/*
 * Copyright (c) 2026 OpenFuyao Contributors.
 * RootPV is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 * http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"gitcode.com/openFuyao/rootpv/internal/rootfs"
	"gitcode.com/openFuyao/rootpv/internal/rootfsd"
)

type fakePodManager struct {
	registered  []rootfsd.PodRootfs
	prepared    []string
	pruneSets   []map[string]struct{}
	registerErr error
	prepareErr  error
}

func (m *fakePodManager) RegisterPod(_ context.Context, pod rootfsd.PodRootfs) error {
	m.registered = append(m.registered, pod)
	return m.registerErr
}

func (m *fakePodManager) PreparePod(_ context.Context, podUID string) error {
	m.prepared = append(m.prepared, podUID)
	return m.prepareErr
}

func (m *fakePodManager) PrunePods(activeUIDs map[string]struct{}) {
	m.pruneSets = append(m.pruneSets, activeUIDs)
}

func TestReconcilePodsRegistersAndPreparesRootfsPod(t *testing.T) {
	ctx := context.Background()
	kubeletRoot := t.TempDir()
	pod := reconcilerPodFixture("pod-uid-1")
	mount := rootfsMountFor(t, kubeletRoot, "pod-uid-1", "pv-a")
	client := fake.NewSimpleClientset(pod, testSysdiskPVC("pvc-uid-a", "pv-a"))
	manager := &fakePodManager{}

	newTestPodReconciler(client, kubeletRoot, manager).reconcilePods(ctx)

	registered := requireRegisteredPod(t, manager, "pod-uid-1")
	requirePVCHostPath(t, registered, "sysdisk", mount)
	requirePrepared(t, manager, "pod-uid-1")
	requirePruneContains(t, manager, "pod-uid-1")
}

func TestReconcilePodsPrunesCompletedPods(t *testing.T) {
	ctx := context.Background()
	kubeletRoot := t.TempDir()
	succeeded := reconcilerPodFixture("pod-succeeded")
	succeeded.Status.Phase = corev1.PodSucceeded
	failed := reconcilerPodFixture("pod-failed")
	failed.Status.Phase = corev1.PodFailed
	client := fake.NewSimpleClientset(succeeded, failed)
	manager := &fakePodManager{}

	newTestPodReconciler(client, kubeletRoot, manager).reconcilePods(ctx)

	requireNoRegistration(t, manager)
	requirePruneExcludes(t, manager, "pod-succeeded")
	requirePruneExcludes(t, manager, "pod-failed")
}

func TestReconcilePodsKeepsRootfsPodWhenPVCDiscoveryFails(t *testing.T) {
	ctx := context.Background()
	kubeletRoot := t.TempDir()
	pod := reconcilerPodFixture("pod-uid-1")
	// 预置一个旧逻辑可命中的兜底目录，确保未注册确实来自 fail closed。
	rootfsMountFor(t, kubeletRoot, "pod-uid-1", "pv-a")
	client := fake.NewSimpleClientset(pod) // PVC 尚未创建，解析 fail closed。
	manager := &fakePodManager{}

	newTestPodReconciler(client, kubeletRoot, manager).reconcilePods(ctx)

	requireNoRegistration(t, manager)
	requirePruneContains(t, manager, "pod-uid-1")
}

func TestReconcilePodsSkipsPruneWhenListFails(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})
	manager := &fakePodManager{}

	newTestPodReconciler(client, t.TempDir(), manager).reconcilePods(ctx)

	requireNoRegistration(t, manager)
	if len(manager.pruneSets) != 0 {
		t.Fatalf("list failure must not prune registrations, got %d prune calls", len(manager.pruneSets))
	}
}

func TestReconcilePodsDoesNotPrepareWhenRegistrationFails(t *testing.T) {
	ctx := context.Background()
	kubeletRoot := t.TempDir()
	pod := reconcilerPodFixture("pod-uid-1")
	rootfsMountFor(t, kubeletRoot, "pod-uid-1", "pv-a")
	client := fake.NewSimpleClientset(pod, testSysdiskPVC("pvc-uid-a", "pv-a"))
	manager := &fakePodManager{registerErr: errors.New("registration failed")}

	newTestPodReconciler(client, kubeletRoot, manager).reconcilePods(ctx)

	requireNoPrepared(t, manager)
	requirePruneContains(t, manager, "pod-uid-1")
}

func TestReconcilePodsKeepsRegistrationWhenPrepareFails(t *testing.T) {
	ctx := context.Background()
	kubeletRoot := t.TempDir()
	pod := reconcilerPodFixture("pod-uid-1")
	rootfsMountFor(t, kubeletRoot, "pod-uid-1", "pv-a")
	client := fake.NewSimpleClientset(pod, testSysdiskPVC("pvc-uid-a", "pv-a"))
	manager := &fakePodManager{prepareErr: errors.New("prepare failed")}

	newTestPodReconciler(client, kubeletRoot, manager).reconcilePods(ctx)

	requireRegisteredPod(t, manager, "pod-uid-1")
	requirePrepared(t, manager, "pod-uid-1")
	requirePruneContains(t, manager, "pod-uid-1")
}

func TestReconcilePodsPrunesPodWithoutRootfsAnnotations(t *testing.T) {
	ctx := context.Background()
	pod := reconcilerPodFixture("pod-uid-1")
	pod.Annotations = nil
	client := fake.NewSimpleClientset(pod)
	manager := &fakePodManager{}

	newTestPodReconciler(client, t.TempDir(), manager).reconcilePods(ctx)

	requireNoRegistration(t, manager)
	requirePruneExcludes(t, manager, "pod-uid-1")
}

func TestReconcilePodsPreparesRootfsThroughRealManager(t *testing.T) {
	ctx := context.Background()
	kubeletRoot := t.TempDir()
	pod := reconcilerPodFixture("pod-uid-1")
	mount := rootfsMountFor(t, kubeletRoot, "pod-uid-1", "pv-a")
	client := fake.NewSimpleClientset(pod, testSysdiskPVC("pvc-uid-a", "pv-a"))
	manager := rootfsd.NewManager(rootfsd.ManagerOptions{
		NodeName:      "node-1",
		MountInfoPath: testMountInfo(t, mount),
	})

	newTestPodReconciler(client, kubeletRoot, manager).reconcilePods(ctx)

	for _, dir := range []string{
		filepath.Join(mount, ".rootpv-anchor", pod.Name, "gpu"),
		filepath.Join(mount, "sysdisk", "inst", "upper"),
		filepath.Join(mount, "sysdisk", "inst", "work"),
		filepath.Join(mount, "sysdisk", "inst", "meta"),
	} {
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("expected prepared rootfs directory %s: %v", dir, err)
		}
	}
}

func testMountInfo(t *testing.T, mountPath string) string {
	t.Helper()
	mountInfo := filepath.Join(t.TempDir(), "mountinfo")
	line := "36 25 0:32 / " + mountPath + " rw,relatime - ext4 /dev/test rw\n"
	if err := os.WriteFile(mountInfo, []byte(line), testFileMode); err != nil {
		t.Fatal(err)
	}
	return mountInfo
}

func TestReconcilePodsKeepsRootfsPodOnInvalidConfig(t *testing.T) {
	ctx := context.Background()
	pod := reconcilerPodFixture("pod-uid-1")
	pod.Annotations[rootfs.AnnotationSpec] = "{" // simple 与 advanced 配置冲突
	client := fake.NewSimpleClientset(pod)
	manager := &fakePodManager{}

	newTestPodReconciler(client, t.TempDir(), manager).reconcilePods(ctx)

	requireNoRegistration(t, manager)
	requirePruneContains(t, manager, "pod-uid-1")
}

func TestReconcilePodsSkipsEmptyNodeName(t *testing.T) {
	ctx := context.Background()
	pod := reconcilerPodFixture("pod-uid-1")
	client := fake.NewSimpleClientset(pod)
	manager := &fakePodManager{}
	reconciler := &podReconciler{
		client:      client,
		kubeletRoot: t.TempDir(),
		manager:     manager,
		pvNames:     newPVCResolver(client),
	}

	reconciler.reconcilePods(ctx)

	requireNoRegistration(t, manager)
	if len(manager.pruneSets) != 0 {
		t.Fatalf("empty node name must not prune registrations, got %d prune calls", len(manager.pruneSets))
	}
}

func TestReconcilePodsListsPodsForCurrentNode(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	var selector string
	client.PrependReactor("list", "pods", func(action ktesting.Action) (bool, runtime.Object, error) {
		selector = action.(ktesting.ListAction).GetListRestrictions().Fields.String()
		return false, nil, nil
	})

	newTestPodReconciler(client, t.TempDir(), &fakePodManager{}).reconcilePods(ctx)

	if selector != "spec.nodeName=node-1" {
		t.Fatalf("expected node-scoped pod list, got selector %q", selector)
	}
}

func TestReconcilePodsSweepsExpiredResolverEntries(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	resolver := newPVCResolver(client)
	key := pvcCacheKey("pod-uid-1", "gpu-cloud", "sysdisk-claim")
	resolver.entries[key] = pvcEntry{pvName: "pv-a", expires: time.Now().Add(-time.Second)}
	reconciler := &podReconciler{
		client:      client,
		nodeName:    "node-1",
		kubeletRoot: t.TempDir(),
		manager:     &fakePodManager{},
		pvNames:     resolver,
	}

	reconciler.reconcilePods(ctx)

	if len(resolver.entries) != 0 {
		t.Fatalf("reconcile must sweep expired resolver entries, left %v", resolver.entries)
	}
}

func newTestPodReconciler(client kubernetes.Interface, kubeletRoot string, manager podRootfsManager) *podReconciler {
	return &podReconciler{
		client:      client,
		nodeName:    "node-1",
		kubeletRoot: kubeletRoot,
		manager:     manager,
		pvNames:     newPVCResolver(client),
	}
}

func reconcilerPodFixture(uid string) *corev1.Pod {
	pod := rootfsPodForTest("gpu-cloud", "gc-"+uid, types.UID(uid))
	pod.Spec.NodeName = "node-1"
	return pod
}

func rootfsMountFor(t *testing.T, kubeletRoot, podUID, pvName string) string {
	t.Helper()
	mount := filepath.Join(kubeletRoot, "pods", podUID, "volumes", "kubernetes.io~csi", pvName, "mount")
	mustMkdirAll(t, mount)
	return mount
}

func requireRegisteredPod(t *testing.T, manager *fakePodManager, podUID string) rootfsd.PodRootfs {
	t.Helper()
	if len(manager.registered) != 1 {
		t.Fatalf("expected exactly one registered pod, got %d", len(manager.registered))
	}
	if manager.registered[0].PodUID != podUID {
		t.Fatalf("expected registered pod %q, got %q", podUID, manager.registered[0].PodUID)
	}
	return manager.registered[0]
}

func requirePrepared(t *testing.T, manager *fakePodManager, podUID string) {
	t.Helper()
	if len(manager.prepared) != 1 || manager.prepared[0] != podUID {
		t.Fatalf("expected prepare for %q, got %v", podUID, manager.prepared)
	}
}

func requireNoPrepared(t *testing.T, manager *fakePodManager) {
	t.Helper()
	if len(manager.prepared) != 0 {
		t.Fatalf("expected no prepare calls, got %v", manager.prepared)
	}
}

func requireNoRegistration(t *testing.T, manager *fakePodManager) {
	t.Helper()
	if len(manager.registered) != 0 {
		t.Fatalf("expected no registrations, got %v", manager.registered)
	}
}

func requirePruneContains(t *testing.T, manager *fakePodManager, podUID string) {
	t.Helper()
	requireSinglePrune(t, manager)
	if _, ok := manager.pruneSets[0][podUID]; !ok {
		t.Fatalf("expected prune set to retain %q, got %v", podUID, manager.pruneSets[0])
	}
}

func requirePruneExcludes(t *testing.T, manager *fakePodManager, podUID string) {
	t.Helper()
	requireSinglePrune(t, manager)
	if _, ok := manager.pruneSets[0][podUID]; ok {
		t.Fatalf("expected prune set to exclude %q, got %v", podUID, manager.pruneSets[0])
	}
}

func requireSinglePrune(t *testing.T, manager *fakePodManager) {
	t.Helper()
	if len(manager.pruneSets) != 1 {
		t.Fatalf("expected exactly one prune call, got %d", len(manager.pruneSets))
	}
}
