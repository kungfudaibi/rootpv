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
	"log"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"gitcode.com/openFuyao/rootpv/internal/rootfs"
	"gitcode.com/openFuyao/rootpv/internal/rootfsd"
)

func StartPodReconciler(ctx context.Context, nodeName, kubeletRoot string, manager *rootfsd.Manager, capabilities CapabilityOptions) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		log.Printf("pod reconciler disabled: in-cluster config unavailable: %v", err)
		return
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		log.Printf("pod reconciler disabled: create Kubernetes client: %v", err)
		return
	}

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	pvNames := newPVCResolver(client)
	for {
		if nodeName != "" && !capabilities.Disabled {
			if err := PublishCapabilityLabels(ctx, client, nodeName, capabilities); err != nil {
				log.Printf("publish rootpv node capabilities: %v", err)
			}
		}
		reconcilePods(ctx, client, nodeName, kubeletRoot, manager, pvNames)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func reconcilePods(ctx context.Context, client kubernetes.Interface, nodeName, kubeletRoot string, manager *rootfsd.Manager, pvNames *pvcResolver) {
	pvNames.Sweep()
	pods, err := client.CoreV1().Pods("").List(ctx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + nodeName,
	})
	if err != nil {
		log.Printf("list local pods: %v", err)
		return
	}
	activeRootfsUIDs := map[string]struct{}{}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if rootfsEnabled(pod) {
			activeRootfsUIDs[string(pod.UID)] = struct{}{}
		}
		podRootfs, ok, err := PodRootfsFromPod(ctx, pod, kubeletRoot, pvNames.PVName)
		if err != nil {
			if rootfsEnabled(pod) {
				log.Printf("pod %s/%s rootfs not ready: %v", pod.Namespace, pod.Name, err)
			}
			continue
		}
		if !ok {
			continue
		}
		if err := manager.RegisterPod(ctx, podRootfs); err != nil {
			log.Printf("register pod %s/%s rootfs: %v", pod.Namespace, pod.Name, err)
			continue
		}
		if err := manager.PreparePod(ctx, podRootfs.PodUID); err != nil {
			log.Printf("prepare pod %s/%s rootfs: %v", pod.Namespace, pod.Name, err)
		}
	}
	manager.PrunePods(activeRootfsUIDs)
}

// PodRootfsFromPod 从 Pod 对象推导 rootfs 注册信息。pvNames 为 nil 时保持
// 旧的仅按名字匹配/单候选兜底行为（测试与兼容路径）；提供解析器时以
// PVC 绑定的 PV 名做确定性匹配。
func PodRootfsFromPod(ctx context.Context, pod *corev1.Pod, kubeletRoot string, pvNames rootfsd.PVNameResolver) (rootfsd.PodRootfs, bool, error) {
	volumes := rootfs.PodPVCVolumes(pod)
	specs, enabled, err := rootfs.ParsePodSpec(pod.Annotations, rootfs.PodContainerNames(pod), volumes)
	if err != nil || !enabled {
		return rootfsd.PodRootfs{}, enabled, err
	}
	pvcHostPaths := map[string]string{}
	for _, spec := range specs {
		if pvcHostPaths[spec.VolumeName] != "" {
			continue
		}
		pvName, err := resolvePVName(ctx, pod.Namespace, spec.PVCName, pvNames)
		if err != nil {
			return rootfsd.PodRootfs{}, true, err
		}
		hostPath, err := rootfsd.DiscoverPVCHostPath(kubeletRoot, string(pod.UID), spec.VolumeName, spec.PVCName, pvName)
		if err != nil {
			return rootfsd.PodRootfs{}, true, err
		}
		pvcHostPaths[spec.VolumeName] = hostPath
	}
	return rootfsd.PodRootfs{
		Namespace:    pod.Namespace,
		PodName:      pod.Name,
		PodUID:       string(pod.UID),
		NodeName:     pod.Spec.NodeName,
		Containers:   rootfs.PodContainerNames(pod),
		PVCHostPaths: pvcHostPaths,
		Specs:        specs,
	}, true, nil
}

// resolvePVName 将 PVC 解析为绑定的 PV 名。解析失败或 PVC 尚未绑定时
// 返回错误（fail closed）：宁可等待下一个 reconcile tick，也不带着
// 未知 PV 名落入按猜测的兜底路径。
func resolvePVName(ctx context.Context, namespace, pvcName string, pvNames rootfsd.PVNameResolver) (string, error) {
	if pvNames == nil {
		return "", nil
	}
	pvName, err := pvNames(ctx, namespace, pvcName)
	if err != nil {
		return "", fmt.Errorf("resolve pv name for pvc %s/%s: %w", namespace, pvcName, err)
	}
	if pvName == "" {
		return "", fmt.Errorf("pvc %s/%s is not bound to a volume yet", namespace, pvcName)
	}
	return pvName, nil
}

func rootfsEnabled(pod *corev1.Pod) bool {
	return rootfs.PersistentRootfsEnabled(pod.Annotations)
}
