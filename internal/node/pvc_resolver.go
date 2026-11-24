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
//
// 缓存以 (Pod UID, namespace, name) 为键：PVC 删除重建并换绑同名声明后，
// 新 Pod 的 UID 不同，首次解析必然重新 GET，不会继承上一代 Pod 缓存的
// 陈旧 PV 名。同一个 Pod 生命周期内 PVC→PV 绑定不可变，TTL 只用于降低
// API 压力。过期条目在访问时即时淘汰，并由 reconcile 循环调用 Sweep
// 周期清理，避免长期运行的节点上随历史 Pod/PVC 无限增长。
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

const (
	defaultPVCCacheTTL = 15 * time.Second
	pvcLookupTimeout   = 5 * time.Second
)

func newPVCResolver(client kubernetes.Interface) *pvcResolver {
	return &pvcResolver{
		client:  client,
		ttl:     defaultPVCCacheTTL,
		entries: make(map[string]pvcEntry),
	}
}

// PVName 返回 PVC 绑定的 PV 名；PVC 存在但尚未绑定时返回空串。
// podUID 参与缓存键，确保同名 PVC 重建后新 Pod 不会复用旧 Pod 的绑定；
// 缺少 Pod UID 时无法安全缓存，直接 fail closed。
func (r *pvcResolver) PVName(ctx context.Context, podUID, namespace, name string) (string, error) {
	if podUID == "" {
		return "", fmt.Errorf("resolve pvc %s/%s: pod UID is required", namespace, name)
	}
	key := pvcCacheKey(podUID, namespace, name)
	if pvName, ok := r.cached(key); ok {
		return pvName, nil
	}
	lookupCtx, cancel := context.WithTimeout(ctx, pvcLookupTimeout)
	defer cancel()
	pvc, err := r.client.CoreV1().PersistentVolumeClaims(namespace).Get(lookupCtx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get pvc %s/%s: %w", namespace, name, err)
	}
	pvName := pvc.Spec.VolumeName
	if pvName == "" {
		return "", nil
	}
	r.store(key, pvName)
	return pvName, nil
}

func pvcCacheKey(podUID, namespace, name string) string {
	return podUID + "/" + namespace + "/" + name
}

func (r *pvcResolver) cached(key string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[key]
	if !ok {
		return "", false
	}
	if time.Now().After(entry.expires) {
		delete(r.entries, key)
		return "", false
	}
	return entry.pvName, true
}

func (r *pvcResolver) store(key, pvName string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries[key] = pvcEntry{pvName: pvName, expires: time.Now().Add(r.ttl)}
}

// Sweep 清理已过期的缓存条目，由周期性 reconcile 循环调用，防止缓存随
// 历史 PVC 无限增长。
func (r *pvcResolver) Sweep() {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, entry := range r.entries {
		if now.After(entry.expires) {
			delete(r.entries, key)
		}
	}
}
