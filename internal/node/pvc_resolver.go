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
	"fmt"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// pvcResolver 实现 rootfsd.PVNameResolver：把 PVC 解析为其绑定的 PV 名。
// PVC→PV 绑定在声明生命周期内稳定，短 TTL 缓存避免 2 秒一次的 reconcile
// 反复查询 API server；未绑定的结果不缓存，绑定完成后下一个 tick 即可
// 观察到，API 错误同样不缓存（fail closed 由调用方处理）。
type pvcResolver struct {
	client kubernetes.Interface
	ttl    time.Duration

	mu      sync.Mutex
	entries map[string]pvcEntry
}

type pvcEntry struct {
	pvName  string
	expires time.Time
}

func newPVCResolver(client kubernetes.Interface) *pvcResolver {
	return &pvcResolver{
		client:  client,
		ttl:     15 * time.Second,
		entries: make(map[string]pvcEntry),
	}
}

// PVName 返回 PVC 绑定的 PV 名；PVC 存在但尚未绑定时返回空串。
func (r *pvcResolver) PVName(ctx context.Context, namespace, name string) (string, error) {
	key := namespace + "/" + name
	if pvName, ok := r.cached(key); ok {
		return pvName, nil
	}
	pvc, err := r.client.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get pvc %s: %w", key, err)
	}
	pvName := pvc.Spec.VolumeName
	if pvName == "" {
		return "", nil
	}
	r.store(key, pvName)
	return pvName, nil
}

func (r *pvcResolver) cached(key string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[key]
	if !ok || time.Now().After(entry.expires) {
		return "", false
	}
	return entry.pvName, true
}

func (r *pvcResolver) store(key, pvName string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries[key] = pvcEntry{pvName: pvName, expires: time.Now().Add(r.ttl)}
}
