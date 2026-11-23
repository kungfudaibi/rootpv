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
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

func TestPVCResolverReturnsBoundPVName(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "sysdisk-claim", Namespace: "gpu-cloud"},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pvc-bound"},
	})
	resolver := newPVCResolver(client)

	pvName, err := resolver.PVName(context.Background(), "pod-uid-1", "gpu-cloud", "sysdisk-claim")
	if err != nil {
		t.Fatalf("PVName: %v", err)
	}
	if pvName != "pvc-bound" {
		t.Fatalf("expected bound PV name, got %q", pvName)
	}
}

func TestPVCResolverDoesNotCacheUnboundClaims(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "sysdisk-claim", Namespace: "gpu-cloud"},
	})
	resolver := newPVCResolver(client)

	pvName, err := resolver.PVName(context.Background(), "pod-uid-1", "gpu-cloud", "sysdisk-claim")
	if err != nil {
		t.Fatalf("PVName: %v", err)
	}
	if pvName != "" {
		t.Fatalf("expected empty PV name for unbound claim, got %q", pvName)
	}
	if len(resolver.entries) != 0 {
		t.Fatalf("unbound claim must not be cached, entries: %v", resolver.entries)
	}
}

func TestPVCResolverEvictsExpiredEntries(t *testing.T) {
	resolver := &pvcResolver{ttl: 10 * time.Millisecond, entries: make(map[string]pvcEntry)}
	freshKey := pvcCacheKey("pod-uid-1", "gpu-cloud", "sysdisk-claim")
	staleKey := pvcCacheKey("pod-uid-1", "gpu-cloud", "stale-claim")
	resolver.store(freshKey, "pvc-bound")
	resolver.entries[staleKey] = pvcEntry{
		pvName:  "pvc-stale",
		expires: time.Now().Add(-time.Second),
	}

	if _, ok := resolver.cached(staleKey); ok {
		t.Fatal("expired entry must not be served")
	}
	if _, ok := resolver.entries[staleKey]; ok {
		t.Fatal("expired entry must be deleted on access")
	}
	if _, ok := resolver.cached(freshKey); !ok {
		t.Fatal("fresh entry must be served")
	}

	time.Sleep(15 * time.Millisecond)
	resolver.Sweep()
	if len(resolver.entries) != 0 {
		t.Fatalf("Sweep must remove expired entries, left: %v", resolver.entries)
	}
}

func TestPVCResolverResolvesFreshBindingForNewPodUID(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset(testSysdiskPVC("pvc-uid-a", "pv-a"))
	resolver := newPVCResolver(client)

	mustResolvePVName(t, resolver, "pod-old", "pv-a")

	// 同名 PVC 删除重建并换绑到 pv-b；fake client 的 UID 也随之变化。
	if _, err := client.CoreV1().PersistentVolumeClaims("gpu-cloud").Update(ctx, testSysdiskPVC("pvc-uid-b", "pv-b"), metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update pvc binding: %v", err)
	}

	// 旧 Pod UID 在 TTL 内继续命中自己的缓存（同一 Pod 生命周期内绑定不可变）。
	mustResolvePVName(t, resolver, "pod-old", "pv-a")
	// 新 Pod UID 首次解析必须重新 GET，立即得到新绑定 pv-b，而不是等待 TTL。
	mustResolvePVName(t, resolver, "pod-new", "pv-b")
}

func TestPVCResolverRefetchesAfterTTL(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset(testSysdiskPVC("pvc-uid-a", "pv-a"))
	resolver := newPVCResolver(client)
	resolver.ttl = time.Millisecond
	mustResolvePVName(t, resolver, "pod-uid-1", "pv-a")

	if _, err := client.CoreV1().PersistentVolumeClaims("gpu-cloud").Update(ctx, testSysdiskPVC("pvc-uid-b", "pv-b"), metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update pvc binding: %v", err)
	}
	time.Sleep(5 * time.Millisecond)
	mustResolvePVName(t, resolver, "pod-uid-1", "pv-b")
}

func TestPVCResolverKeepsNamespacesSeparate(t *testing.T) {
	client := fake.NewSimpleClientset(
		testPVC("gpu-cloud-a", "sysdisk-claim", "pvc-uid-a", "pv-a"),
		testPVC("gpu-cloud-b", "sysdisk-claim", "pvc-uid-b", "pv-b"),
	)
	resolver := newPVCResolver(client)

	mustResolvePVNameInNamespace(t, resolver, "pod-uid-1", "gpu-cloud-a", "sysdisk-claim", "pv-a")
	mustResolvePVNameInNamespace(t, resolver, "pod-uid-1", "gpu-cloud-b", "sysdisk-claim", "pv-b")
}

func TestPVCResolverRejectsEmptyPodUID(t *testing.T) {
	resolver := newPVCResolver(fake.NewSimpleClientset(testSysdiskPVC("pvc-uid-a", "pv-a")))

	_, err := resolver.PVName(context.Background(), "", "gpu-cloud", "sysdisk-claim")
	if err == nil || !strings.Contains(err.Error(), "pod UID is required") {
		t.Fatalf("expected empty pod UID to fail closed, got %v", err)
	}
	requireEmptyCache(t, resolver)
}

func TestPVCResolverDoesNotCacheLookupErrors(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	resolver := newPVCResolver(client)

	if _, err := resolver.PVName(ctx, "pod-uid-1", "gpu-cloud", "missing-claim"); err == nil {
		t.Fatal("expected missing PVC to return an error")
	}
	requireEmptyCache(t, resolver)

	if _, err := client.CoreV1().PersistentVolumeClaims("gpu-cloud").Create(ctx, testSysdiskPVC("pvc-uid-a", "pv-a"), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create pvc: %v", err)
	}
	mustResolvePVName(t, resolver, "pod-uid-1", "pv-a")
}

func mustResolvePVName(t *testing.T, resolver *pvcResolver, podUID, want string) {
	t.Helper()
	mustResolvePVNameInNamespace(t, resolver, podUID, "gpu-cloud", "sysdisk-claim", want)
}

func mustResolvePVNameInNamespace(t *testing.T, resolver *pvcResolver, podUID, namespace, name, want string) {
	t.Helper()
	got, err := resolver.PVName(context.Background(), podUID, namespace, name)
	if err != nil {
		t.Fatalf("PVName for pod %s pvc %s/%s: %v", podUID, namespace, name, err)
	}
	if got != want {
		t.Fatalf("pod %s pvc %s/%s: expected PV %q, got %q", podUID, namespace, name, want, got)
	}
}

func requireEmptyCache(t *testing.T, resolver *pvcResolver) {
	t.Helper()
	if len(resolver.entries) != 0 {
		t.Fatalf("resolver cache must be empty, entries: %v", resolver.entries)
	}
}

func TestPVCResolverConcurrentAccess(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset(testSysdiskPVC("pvc-uid-a", "pv-a"))
	resolver := newPVCResolver(client)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			podUID := "pod-uid-" + string(rune('a'+i))
			for j := 0; j < 32; j++ {
				if pvName, err := resolver.PVName(ctx, podUID, "gpu-cloud", "sysdisk-claim"); err != nil {
					t.Errorf("PVName: %v", err)
					return
				} else if pvName != "pv-a" {
					t.Errorf("unexpected PV name %q", pvName)
					return
				}
				resolver.Sweep()
			}
		}(i)
	}
	wg.Wait()
}

func testSysdiskPVC(uid types.UID, pvName string) *corev1.PersistentVolumeClaim {
	return testPVC("gpu-cloud", "sysdisk-claim", uid, pvName)
}

func testPVC(namespace, name string, uid types.UID, pvName string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			UID:       uid,
		},
		Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
	}
}
