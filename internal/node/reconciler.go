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
	if nodeName == "" {
		log.Printf("pod reconciler disabled: node name is empty")
		return
	}
	client, ok := newPodReconcilerClient()
	if !ok {
		return
	}
	reconciler := &podReconciler{
		client:      client,
		nodeName:    nodeName,
		kubeletRoot: kubeletRoot,
		manager:     manager,
		pvNames:     newPVCResolver(client),
	}
	reconciler.run(ctx, capabilities)
}

func newPodReconcilerClient() (kubernetes.Interface, bool) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		log.Printf("pod reconciler disabled: in-cluster config unavailable: %v", err)
		return nil, false
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		log.Printf("pod reconciler disabled: create Kubernetes client: %v", err)
		return nil, false
	}
	return client, true
}

const (
	podReconcileInterval = 2 * time.Second
	podReconcileTimeout  = 30 * time.Second
)

func (r *podReconciler) run(ctx context.Context, capabilities CapabilityOptions) {
	ticker := time.NewTicker(podReconcileInterval)
	defer ticker.Stop()
	for {
		r.reconcileCycle(ctx, capabilities)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *podReconciler) reconcileCycle(ctx context.Context, capabilities CapabilityOptions) {
	cycleCtx, cancel := context.WithTimeout(ctx, podReconcileTimeout)
	defer cancel()
	publishNodeCapabilities(cycleCtx, r.client, r.nodeName, capabilities)
	r.reconcilePods(cycleCtx)
}

func publishNodeCapabilities(
	ctx context.Context,
	client kubernetes.Interface,
	nodeName string,
	capabilities CapabilityOptions,
) {
	if nodeName == "" || capabilities.Disabled {
		return
	}
	if err := PublishCapabilityLabels(ctx, client, nodeName, capabilities); err != nil {
		log.Printf("publish rootpv node capabilities: %v", err)
	}
}

// podRootfsManager 是 reconciler 依赖的 rootfsd.Manager 子集，便于在
// 单元测试中隔离注册、准备与清理行为。
type podRootfsManager interface {
	RegisterPod(ctx context.Context, pod rootfsd.PodRootfs) error
	PreparePod(ctx context.Context, podUID string) error
	PrunePods(activeUIDs map[string]struct{})
}

// podReconciler 持有周期性 Pod 同步所需的节点上下文，避免在函数间传递
// 过多参数。
type podReconciler struct {
	client      kubernetes.Interface
	nodeName    string
	kubeletRoot string
	manager     podRootfsManager
	pvNames     *pvcResolver
}

func (r *podReconciler) reconcilePods(ctx context.Context) {
	if r.nodeName == "" {
		log.Printf("pod reconciler skipped: node name is empty")
		return
	}
	if r.pvNames != nil {
		r.pvNames.Sweep()
	}
	pods, err := r.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + r.nodeName,
	})
	if err != nil {
		log.Printf("list local pods: %v", err)
		return
	}
	activeRootfsUIDs := map[string]struct{}{}
	for i := range pods.Items {
		r.reconcilePod(ctx, &pods.Items[i], activeRootfsUIDs)
	}
	r.manager.PrunePods(activeRootfsUIDs)
}

func (r *podReconciler) reconcilePod(ctx context.Context, pod *corev1.Pod, activeRootfsUIDs map[string]struct{}) {
	if podCompleted(pod) {
		return
	}
	enabled := rootfsEnabled(pod)
	markActiveRootfs(activeRootfsUIDs, pod, enabled)
	podRootfs, ok := r.podRootfs(ctx, pod, enabled)
	if !ok {
		return
	}
	r.registerPodRootfs(ctx, podRootfs)
}

func podCompleted(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

func markActiveRootfs(activeRootfsUIDs map[string]struct{}, pod *corev1.Pod, enabled bool) {
	if !enabled || activeRootfsUIDs == nil {
		return
	}
	activeRootfsUIDs[string(pod.UID)] = struct{}{}
}

func (r *podReconciler) podRootfs(ctx context.Context, pod *corev1.Pod, enabled bool) (rootfsd.PodRootfs, bool) {
	var resolvePV rootfsd.PVNameResolver
	if r.pvNames != nil {
		resolvePV = r.pvNames.PVName
	}
	podRootfs, ok, err := PodRootfsFromPod(ctx, pod, r.kubeletRoot, resolvePV)
	if err != nil {
		if enabled {
			log.Printf("pod %s/%s rootfs not ready: %v", pod.Namespace, pod.Name, err)
		}
		return rootfsd.PodRootfs{}, false
	}
	return podRootfs, ok
}

func (r *podReconciler) registerPodRootfs(ctx context.Context, podRootfs rootfsd.PodRootfs) {
	if err := r.manager.RegisterPod(ctx, podRootfs); err != nil {
		log.Printf("register pod %s/%s rootfs: %v", podRootfs.Namespace, podRootfs.PodName, err)
		return
	}
	if err := r.manager.PreparePod(ctx, podRootfs.PodUID); err != nil {
		log.Printf("prepare pod %s/%s rootfs: %v", podRootfs.Namespace, podRootfs.PodName, err)
	}
}

// PodRootfsFromPod 从 Pod 对象推导 rootfs 注册信息。pvNames 为 nil 时保持
// 旧的仅按名字匹配/单候选兜底行为（测试与兼容路径）；提供解析器时以
// PVC 绑定的 PV 名做确定性匹配。
func PodRootfsFromPod(
	ctx context.Context,
	pod *corev1.Pod,
	kubeletRoot string,
	pvNames rootfsd.PVNameResolver,
) (rootfsd.PodRootfs, bool, error) {
	volumes := rootfs.PodPVCVolumes(pod)
	specs, enabled, err := rootfs.ParsePodSpec(pod.Annotations, rootfs.PodContainerNames(pod), volumes)
	if err != nil || !enabled {
		return rootfsd.PodRootfs{}, enabled, err
	}
	pvcHostPaths, err := resolvePVCHostPaths(ctx, pod, kubeletRoot, specs, pvNames)
	if err != nil {
		return rootfsd.PodRootfs{}, true, err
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

func resolvePVCHostPaths(
	ctx context.Context,
	pod *corev1.Pod,
	kubeletRoot string,
	specs []rootfs.ContainerRootfsSpec,
	pvNames rootfsd.PVNameResolver,
) (map[string]string, error) {
	pvcHostPaths := map[string]string{}
	for _, spec := range specs {
		if pvcHostPaths[spec.VolumeName] != "" {
			continue
		}
		hostPath, err := resolvePVCHostPath(ctx, pod, kubeletRoot, spec, pvNames)
		if err != nil {
			return nil, err
		}
		pvcHostPaths[spec.VolumeName] = hostPath
	}
	return pvcHostPaths, nil
}

func resolvePVCHostPath(
	ctx context.Context,
	pod *corev1.Pod,
	kubeletRoot string,
	spec rootfs.ContainerRootfsSpec,
	pvNames rootfsd.PVNameResolver,
) (string, error) {
	pvName, err := resolvePVName(ctx, pod, spec.PVCName, pvNames)
	if err != nil {
		return "", err
	}
	return rootfsd.DiscoverPVCHostPath(kubeletRoot, string(pod.UID), spec.VolumeName, spec.PVCName, pvName)
}

// resolvePVName 将 Pod 挂载的 PVC 解析为绑定的 PV 名。解析失败或 PVC 尚未
// 绑定时返回错误（fail closed）：宁可等待下一个 reconcile tick，也不带着
// 未知 PV 名落入按猜测的兜底路径。Pod UID 会传给解析器，使同名 PVC 重建
// 后新 Pod 首次解析就读取当前绑定，而不是复用旧 Pod 的缓存。
func resolvePVName(
	ctx context.Context,
	pod *corev1.Pod,
	pvcName string,
	pvNames rootfsd.PVNameResolver,
) (string, error) {
	if pvNames == nil {
		return "", nil
	}
	pvName, err := pvNames(ctx, string(pod.UID), pod.Namespace, pvcName)
	if err != nil {
		return "", fmt.Errorf("resolve pv name for pvc %s/%s: %w", pod.Namespace, pvcName, err)
	}
	if pvName == "" {
		return "", fmt.Errorf("pvc %s/%s is not bound to a volume yet", pod.Namespace, pvcName)
	}
	return pvName, nil
}

func rootfsEnabled(pod *corev1.Pod) bool {
	return rootfs.PersistentRootfsEnabled(pod.Annotations)
}
