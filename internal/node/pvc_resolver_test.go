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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestPVCResolverReturnsBoundPVName(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "sysdisk-claim", Namespace: "gpu-cloud"},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pvc-bound"},
	})
	resolver := newPVCResolver(client)

	pvName, err := resolver.PVName(context.Background(), "gpu-cloud", "sysdisk-claim")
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

	pvName, err := resolver.PVName(context.Background(), "gpu-cloud", "sysdisk-claim")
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
	resolver.store("gpu-cloud/sysdisk-claim", "pvc-bound")
	resolver.entries["gpu-cloud/stale-claim"] = pvcEntry{
		pvName:  "pvc-stale",
		expires: time.Now().Add(-time.Second),
	}

	if _, ok := resolver.cached("gpu-cloud/stale-claim"); ok {
		t.Fatal("expired entry must not be served")
	}
	if _, ok := resolver.entries["gpu-cloud/stale-claim"]; ok {
		t.Fatal("expired entry must be deleted on access")
	}
	if _, ok := resolver.cached("gpu-cloud/sysdisk-claim"); !ok {
		t.Fatal("fresh entry must be served")
	}

	time.Sleep(15 * time.Millisecond)
	resolver.Sweep()
	if len(resolver.entries) != 0 {
		t.Fatalf("Sweep must remove expired entries, left: %v", resolver.entries)
	}
}
