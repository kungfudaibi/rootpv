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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"gitcode.com/openFuyao/rootpv/internal/rootfs"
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
	for _, dir := range []string{sysdiskMount, dataMount} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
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
	pvNames := func(ctx context.Context, namespace, pvcName string) (string, error) {
		if pvcName == "sysdisk-claim" {
			return "pvc-11111111-2222-3333-4444-555555555555", nil
		}
		return "pvc-99999999-8888-7777-6666-555555555555", nil
	}

	got, ok, err := PodRootfsFromPod(context.Background(), pod, tmp, pvNames)
	if err != nil {
		t.Fatalf("PodRootfsFromPod: %v", err)
	}
	if !ok {
		t.Fatalf("expected enabled pod")
	}
	if got.PVCHostPaths["sysdisk"] != sysdiskMount {
		t.Fatalf("expected sysdisk host path %q, got %q", sysdiskMount, got.PVCHostPaths["sysdisk"])
	}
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
	pvNames := func(ctx context.Context, namespace, pvcName string) (string, error) {
		return "", nil
	}

	_, _, err := PodRootfsFromPod(context.Background(), pod, t.TempDir(), pvNames)
	if err == nil {
		t.Fatal("expected unbound PVC to fail closed instead of guessing a fallback path")
	}
}
