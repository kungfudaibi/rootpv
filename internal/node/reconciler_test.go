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
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"gitcode.com/openFuyao/rootpv/internal/rootfs"
	"gitcode.com/openFuyao/rootpv/internal/rootfsd"
)

func TestPodRootfsFromPodBuildsRootfsRegistration(t *testing.T) {
	tmp := t.TempDir()
	mountPath := filepath.Join(tmp, "pods", "pod-uid-1", "volumes", "kubernetes.io~local-volume", "rootfs-pvc")
	if err := os.MkdirAll(mountPath, 0o755); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gpu-dev",
			Namespace: "ai-dev",
			UID:       types.UID("pod-uid-1"),
			Annotations: map[string]string{
				rootfs.AnnotationEnabled:   "true",
				rootfs.AnnotationContainer: "dev",
				rootfs.AnnotationVolume:    "rootfs-pvc",
				rootfs.AnnotationPath:      "containers/dev",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "nv-test-gpu2",
			Volumes: []corev1.Volume{{
				Name: "rootfs-pvc",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "gpu-dev-rootfs"},
				},
			}},
			Containers: []corev1.Container{{Name: "dev"}},
		},
	}

	got, ok, err := PodRootfsFromPod(context.Background(), pod, tmp, nil)
	if err != nil {
		t.Fatalf("PodRootfsFromPod: %v", err)
	}
	if !ok {
		t.Fatalf("expected enabled pod")
	}
	if got.PodUID != "pod-uid-1" || got.NodeName != "nv-test-gpu2" {
		t.Fatalf("unexpected pod identity: %+v", got)
	}
	if got.PVCHostPaths["rootfs-pvc"] != mountPath {
		t.Fatalf("unexpected pvc host path: %q", got.PVCHostPaths["rootfs-pvc"])
	}
	if len(got.Specs) != 1 || got.Specs[0].PVCName != "gpu-dev-rootfs" {
		t.Fatalf("unexpected rootfs specs: %+v", got.Specs)
	}
}

func TestPodRootfsFromPodIgnoresUnannotatedPod(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "plain", Namespace: "default", UID: types.UID("uid")},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app"}}},
	}
	_, ok, err := PodRootfsFromPod(context.Background(), pod, t.TempDir(), nil)
	if err != nil {
		t.Fatalf("PodRootfsFromPod: %v", err)
	}
	if ok {
		t.Fatalf("expected unannotated pod to be ignored")
	}
}

func TestRootfsEnabledAcceptsWrapperMarker(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
		rootfs.AnnotationEnabled:        "wrapper",
		rootfs.AnnotationWrapperEnabled: "true",
	}}}
	if !rootfsEnabled(pod) {
		t.Fatal("wrapper marker must keep the pod registered for rootfs reconciliation")
	}
}

func TestPodRootfsFromPodMatchesBoundPVWithMultipleCSIVolumes(t *testing.T) {
	tmp := t.TempDir()
	sysdiskMount := filepath.Join(tmp, "pods", "pod-uid-2", "volumes", "kubernetes.io~csi", "pvc-11111111-2222-3333-4444-555555555555", "mount")
	dataMount := filepath.Join(tmp, "pods", "pod-uid-2", "volumes", "kubernetes.io~csi", "pvc-99999999-8888-7777-6666-555555555555", "mount")
	mustMkdirAll(t, sysdiskMount, dataMount)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gc-inst-1",
			Namespace: "gpu-cloud",
			UID:       types.UID("pod-uid-2"),
			Annotations: map[string]string{
				rootfs.AnnotationEnabled:   "true",
				rootfs.AnnotationContainer: "gpu",
				rootfs.AnnotationVolume:    "sysdisk",
				rootfs.AnnotationPath:      "sysdisk/inst-1",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-1",
			Volumes: []corev1.Volume{
				{Name: "sysdisk", VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "sysdisk-claim"},
				}},
				{Name: "data", VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-claim"},
				}},
			},
			Containers: []corev1.Container{{Name: "gpu"}},
		},
	}
	pvNames := func(ctx context.Context, podUID, namespace, pvcName string) (string, error) {
		return map[string]string{
			"sysdisk-claim": "pvc-11111111-2222-3333-4444-555555555555",
			"data-claim":    "pvc-99999999-8888-7777-6666-555555555555",
		}[pvcName], nil
	}

	got := mustPodRootfs(t, context.Background(), pod, tmp, pvNames)
	requirePVCHostPath(t, got, "sysdisk", sysdiskMount)
}

func TestPodRootfsFromPodFailsClosedOnUnboundPVC(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gc-inst-2",
			Namespace: "gpu-cloud",
			UID:       types.UID("pod-uid-3"),
			Annotations: map[string]string{
				rootfs.AnnotationEnabled:   "true",
				rootfs.AnnotationContainer: "gpu",
				rootfs.AnnotationVolume:    "sysdisk",
				rootfs.AnnotationPath:      "sysdisk/inst-2",
			},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "sysdisk",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "sysdisk-claim"},
				},
			}},
			Containers: []corev1.Container{{Name: "gpu"}},
		},
	}
	pvNames := func(ctx context.Context, podUID, namespace, pvcName string) (string, error) {
		return "", nil
	}
	// 预置一个按旧逻辑可以命中的兜底目录，确保 fail closed 不是因为目录缺失。
	kubeletRoot := t.TempDir()
	fallbackMount := filepath.Join(kubeletRoot, "pods", "pod-uid-3", "volumes", "kubernetes.io~local-volume", "sysdisk")
	mustMkdirAll(t, fallbackMount)

	_, _, err := PodRootfsFromPod(context.Background(), pod, kubeletRoot, pvNames)
	if err == nil || !strings.Contains(err.Error(), "is not bound to a volume yet") {
		t.Fatalf("expected unbound PVC to fail closed before path discovery, got %v", err)
	}
}

func TestPodRootfsFromPodResolvesFreshBindingForRecreatedPVC(t *testing.T) {
	ctx := context.Background()
	kubeletRoot := t.TempDir()
	oldPodMount := filepath.Join(kubeletRoot, "pods", "pod-old", "volumes", "kubernetes.io~csi", "pv-a", "mount")
	newPodStaleMount := filepath.Join(kubeletRoot, "pods", "pod-new", "volumes", "kubernetes.io~csi", "pv-a", "mount")
	newPodBoundMount := filepath.Join(kubeletRoot, "pods", "pod-new", "volumes", "kubernetes.io~csi", "pv-b", "mount")
	mustMkdirAll(t, oldPodMount, newPodStaleMount)

	client := fake.NewSimpleClientset(testSysdiskPVC("pvc-uid-a", "pv-a"))
	resolver := newPVCResolver(client)

	oldPod := rootfsPodForTest("gpu-cloud", "gc-inst-old", "pod-old")
	oldRootfs := mustPodRootfs(t, ctx, oldPod, kubeletRoot, resolver.PVName)
	requirePVCHostPath(t, oldRootfs, "sysdisk", oldPodMount)

	// 同名 PVC 删除重建并换绑到 pv-b，新 Pod UID 不应命中旧 Pod 的缓存。
	if _, err := client.CoreV1().PersistentVolumeClaims("gpu-cloud").Update(ctx, testSysdiskPVC("pvc-uid-b", "pv-b"), metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update pvc binding: %v", err)
	}
	newPod := rootfsPodForTest("gpu-cloud", "gc-inst-new", "pod-new")

	// 只挂载了旧 PV 时，新 Pod 必须等待重试，不能把旧卷误判为系统盘。
	_, _, err := PodRootfsFromPod(ctx, newPod, kubeletRoot, resolver.PVName)
	requireNotMounted(t, err)

	mustMkdirAll(t, newPodBoundMount)
	newRootfs := mustPodRootfs(t, ctx, newPod, kubeletRoot, resolver.PVName)
	requirePVCHostPath(t, newRootfs, "sysdisk", newPodBoundMount)
}

func mustMkdirAll(t *testing.T, dirs ...string) {
	t.Helper()
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

func mustPodRootfs(t *testing.T, ctx context.Context, pod *corev1.Pod, kubeletRoot string, pvNames rootfsd.PVNameResolver) rootfsd.PodRootfs {
	t.Helper()
	got, ok, err := PodRootfsFromPod(ctx, pod, kubeletRoot, pvNames)
	if err != nil || !ok {
		t.Fatalf("PodRootfsFromPod for pod %s/%s: ok=%v err=%v", pod.Namespace, pod.Name, ok, err)
	}
	return got
}

func requirePVCHostPath(t *testing.T, podRootfs rootfsd.PodRootfs, volumeName, want string) {
	t.Helper()
	if got := podRootfs.PVCHostPaths[volumeName]; got != want {
		t.Fatalf("expected volume %q host path %q, got %q", volumeName, want, got)
	}
}

func requireNotMounted(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "PVC host path is not mounted yet") {
		t.Fatalf("expected pod to wait for the bound PV, got %v", err)
	}
}

func rootfsPodForTest(namespace, name string, uid types.UID) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			UID:       uid,
			Annotations: map[string]string{
				rootfs.AnnotationEnabled:   "true",
				rootfs.AnnotationContainer: "gpu",
				rootfs.AnnotationVolume:    "sysdisk",
				rootfs.AnnotationPath:      "sysdisk/inst",
			},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "sysdisk",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "sysdisk-claim"},
				},
			}},
			Containers: []corev1.Container{{Name: "gpu"}},
		},
	}
}
