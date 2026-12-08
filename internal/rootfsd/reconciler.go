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

package rootfsd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/containerd/containerd"
	"github.com/containerd/errdefs"

	"gitcode.com/openFuyao/rootpv/internal/config"
	"gitcode.com/openFuyao/rootpv/internal/crio"
	"gitcode.com/openFuyao/rootpv/internal/rootfsstate"
	"gitcode.com/openFuyao/rootpv/internal/runtimeargs"
)

type ProcessChecker interface {
	Alive(rootfsstate.ProcessIdentity) bool
}

type RecoveryCleaner interface {
	Cleanup(context.Context, rootfsstate.State) error
}

// RuntimeStateChecker checks whether containerd still owns the task, including
// stopped tasks whose shim has yet to finish kill/delete and needs routing state.
type RuntimeStateChecker interface {
	Present(context.Context, rootfsstate.State) (bool, error)
}

type Reconciler struct {
	RuntimeRoot string
	Leases      *LeaseManager
	Processes   ProcessChecker
	Runtime     RuntimeStateChecker
	Cleaner     RecoveryCleaner
	removeAll   func(string) error
}

type recoveryResult struct {
	recoveredStates map[string]struct{}
	releasedStates  map[string]struct{}
	missingLeases   map[string]struct{}
	err             error
}

// recoveredStateCleaner 汇集恢复清理所需的依赖和本轮恢复结果。
// 使用该结构避免在清理函数间传递过多参数。
type recoveredStateCleaner struct {
	reconciler Reconciler
	processes  ProcessChecker
	runtime    RuntimeStateChecker
	cleaner    RecoveryCleaner
	recovery   recoveryResult
}

func (r Reconciler) Reconcile(ctx context.Context) error {
	if r.RuntimeRoot == "" || r.Leases == nil {
		return fmt.Errorf("reconciler runtime root and lease manager are required")
	}
	states, err := scanRuntimeStates(r.RuntimeRoot)
	if err != nil {
		return err
	}
	recovery := r.recoverStates(ctx, states)
	return errors.Join(recovery.err, r.cleanupRecoveredStates(ctx, states, recovery), r.cleanupCRIORouting(ctx))
}

// recoverStates 尝试恢复每个状态的租约。单个状态损坏时保留错误并继续，
// 使已释放租约的残留 runtime state 仍可以在本轮清理。
func (r Reconciler) recoverStates(ctx context.Context, states []rootfsstate.State) recoveryResult {
	result := recoveryResult{
		recoveredStates: make(map[string]struct{}),
		releasedStates:  make(map[string]struct{}),
		missingLeases:   make(map[string]struct{}),
	}
	for _, state := range states {
		released, err := r.Leases.Recover(ctx, state)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				// PVC 已被 kubelet 删除时，lease 元数据会一并消失。此时没有
				// 可释放的锁，但仍必须清除 host 上可能残留的 runtime/Overlay 状态。
				result.recoveredStates[state.ContainerID] = struct{}{}
				result.missingLeases[state.ContainerID] = struct{}{}
				continue
			}
			result.err = errors.Join(result.err, fmt.Errorf("recover lease for %s: %w", state.ContainerID, err))
			continue
		}
		result.recoveredStates[state.ContainerID] = struct{}{}
		if released {
			result.releasedStates[state.LeaseID] = struct{}{}
		}
	}
	return result
}

func (r Reconciler) cleanupRecoveredStates(
	ctx context.Context,
	states []rootfsstate.State,
	recovery recoveryResult,
) error {
	processes := r.Processes
	if processes == nil {
		processes = ProcProcessChecker{}
	}
	runtime := r.Runtime
	if runtime == nil {
		runtime = ContainerdRuntimeStateChecker{}
	}
	cleaner := r.Cleaner
	if cleaner == nil {
		cleaner = FailClosedRecoveryCleaner{}
	}
	var cleanupErr error
	stateCleaner := recoveredStateCleaner{
		reconciler: r,
		processes:  processes,
		runtime:    runtime,
		cleaner:    cleaner,
		recovery:   recovery,
	}
	for _, state := range states {
		if _, recovered := recovery.recoveredStates[state.ContainerID]; !recovered {
			continue
		}
		if err := stateCleaner.cleanup(ctx, state); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
		}
	}
	return cleanupErr
}

func (c recoveredStateCleaner) cleanup(ctx context.Context, state rootfsstate.State) error {
	// Release 已成功时，前一轮已经完成了外部资源清理；此处只重试删除
	// runtime state，避免再次撤销或清理已释放的租约。
	if _, released := c.recovery.releasedStates[state.LeaseID]; released {
		if err := c.reconciler.finishRecoveredState(ctx, state); err != nil {
			return fmt.Errorf("remove released runtime state for %s: %w", state.ContainerID, err)
		}
		return nil
	}
	retained, err := retainRecoveredState(ctx, state, c.processes, c.runtime)
	if err != nil {
		return fmt.Errorf("inspect recovered runtime state for %s: %w", state.ContainerID, err)
	}
	if retained {
		return nil
	}
	// The shim may have released the lease while the task lookup was in flight.
	// Its namespace can already be gone; only the stale state remains to remove.
	if c.reconciler.Leases.isReleased(state.LeaseID) {
		return c.reconciler.finishRecoveredState(ctx, state)
	}
	if state.Phase == rootfsstate.PhaseCreatingPending && state.AttemptStatus == rootfsstate.AttemptPending {
		if err := c.reconciler.Leases.RevokeCreate(ctx, state.LeaseID, state.AttemptToken); err != nil {
			return fmt.Errorf("revoke dead create attempt for %s: %w", state.ContainerID, err)
		}
	}
	if err := c.cleaner.Cleanup(ctx, state); err != nil {
		return fmt.Errorf("cleanup recovered state for %s: %w", state.ContainerID, err)
	}
	if _, missingLease := c.recovery.missingLeases[state.ContainerID]; missingLease {
		return c.reconciler.finishRecoveredState(ctx, state)
	}
	if _, err := c.reconciler.Leases.Release(ctx, state.LeaseID); err != nil {
		return fmt.Errorf("release recovered lease for %s: %w", state.ContainerID, err)
	}
	if err := c.reconciler.finishRecoveredState(ctx, state); err != nil {
		return fmt.Errorf("remove recovered state for %s: %w", state.ContainerID, err)
	}
	return nil
}

func (r Reconciler) removeRuntimeState(containerID string) error {
	removeAll := r.removeAll
	if removeAll == nil {
		removeAll = os.RemoveAll
	}
	return removeAll(filepath.Join(r.RuntimeRoot, containerID))
}

func retainRecoveredState(
	ctx context.Context,
	state rootfsstate.State,
	processes ProcessChecker,
	runtime RuntimeStateChecker,
) (bool, error) {
	// The delegate can exit before the wrapper commits create and hands the
	// task back to the shim. Absence from containerd is not an orphan yet.
	sameBoot := true
	if state.RuntimeProvider == crio.Provider {
		var err error
		sameBoot, err = sameCRIOBoot(state)
		if err != nil {
			return false, err
		}
	}
	if sameBoot && processes.Alive(state.Wrapper) {
		return true, nil
	}
	if state.FormatVersion == rootfsstate.FormatShimV1 {
		// Kata/virtiofs may still hold a write layer even after a task exits.
		// Only the shim Delete path releases it while either owner is alive.
		return sameBoot && processes.Alive(state.Shim), nil
	}
	if state.FormatVersion == rootfsstate.FormatDelegationV1 && state.RootfsEnabled {
		return runtime.Present(ctx, state)
	}
	switch state.Phase {
	case rootfsstate.PhaseCreated:
		if state.RuntimeProvider == crio.Provider {
			return crioRuntimePresent(ctx, state)
		}
		return true, nil
	case rootfsstate.PhaseCreatingRegistered:
		return sameBoot && state.Delegate.Valid() && processes.Alive(state.Delegate), nil
	default:
		return false, nil
	}
}

func scanRuntimeStates(runtimeRoot string) ([]rootfsstate.State, error) {
	entries, err := os.ReadDir(runtimeRoot)
	if os.IsNotExist(err) {
		if err := os.MkdirAll(runtimeRoot, 0o755); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	states := make([]rootfsstate.State, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		state, err := rootfsstate.Load(runtimeRoot, entry.Name())
		// Normal delete can remove the file after ReadDir. Check the read itself,
		// rather than a preceding Stat that leaves a second disappearance window.
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("load runtime state %s: %w", entry.Name(), err)
		}
		if state.FormatVersion == rootfsstate.FormatShimV1 || state.FormatVersion == rootfsstate.FormatFlatV1 || recoverableDelegationState(state) {
			states = append(states, state)
		}
	}
	return states, nil
}

// recoverableDelegationState 仅恢复实际创建了持久化根文件系统的委托状态。
// 沙箱和普通 runtime 的路由状态不持有 PVC 租约，不能参与 RootPV 的回收流程。
func recoverableDelegationState(state rootfsstate.State) bool {
	return state.FormatVersion == rootfsstate.FormatDelegationV1 && state.RootfsEnabled &&
		state.LeaseID != "" && state.MetaDir != "" && state.MergedDir != ""
}

// ContainerdRuntimeStateChecker uses task ownership, not process liveness.
// A stopped task still belongs to the shim until its Delete completes.
type ContainerdRuntimeStateChecker struct{}

// Present retains delegation evidence until containerd no longer has the task.
func (ContainerdRuntimeStateChecker) Present(ctx context.Context, state rootfsstate.State) (bool, error) {
	if state.RuntimeProvider == crio.Provider {
		return crioRuntimePresent(ctx, state)
	}
	namespace := state.RuntimeNamespace
	if namespace == "" {
		namespace = "k8s.io"
	}
	client, err := containerd.New("/run/containerd/containerd.sock", containerd.WithDefaultNamespace(namespace))
	if err != nil {
		return false, fmt.Errorf("connect containerd: %w", err)
	}
	defer client.Close()
	container, err := client.LoadContainer(ctx, state.ContainerID)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("load containerd container: %w", err)
	}
	_, err = container.Task(ctx, nil)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("load containerd task: %w", err)
	}
	return true, nil
}

type ProcProcessChecker struct{}

func (ProcProcessChecker) Alive(identity rootfsstate.ProcessIdentity) bool {
	if !identity.Valid() {
		return false
	}
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", identity.PID))
	if err != nil {
		return false
	}
	closeParen := strings.LastIndexByte(string(data), ')')
	if closeParen < 0 {
		return false
	}
	fields := strings.Fields(string(data[closeParen+1:]))
	if len(fields) <= 19 {
		return false
	}
	startTime, err := strconv.ParseUint(fields[19], 10, 64)
	return err == nil && startTime == identity.StartTime
}

type FailClosedRecoveryCleaner struct{}

func (FailClosedRecoveryCleaner) Cleanup(_ context.Context, state rootfsstate.State) error {
	return fmt.Errorf("recovery_cleanup_required: phase=%s merged=%s", state.Phase, state.MergedDir)
}

type NamespaceRecoveryCleaner struct {
	ProcRoot string
	Nsenter  string
}

func (c NamespaceRecoveryCleaner) Cleanup(ctx context.Context, state rootfsstate.State) error {
	if state.RuntimeProvider == crio.Provider {
		same, err := sameCRIOBoot(state)
		if err != nil {
			return err
		}
		if same {
			if err := c.cleanupNamespace(ctx, state); err != nil {
				return err
			}
		}
		return crioStorage(state).Release(ctx, state.ContainerID)
	}
	return c.cleanupNamespace(ctx, state)
}

func (c NamespaceRecoveryCleaner) cleanupNamespace(ctx context.Context, state rootfsstate.State) error {
	if state.MountNamespace == 0 {
		return fmt.Errorf("mount_namespace_unknown: container=%s", state.ContainerID)
	}
	procRoot := c.ProcRoot
	if procRoot == "" {
		procRoot = "/proc"
	}
	holder, err := findMountNamespaceHolder(procRoot, state.MountNamespace)
	if err != nil {
		return err
	}
	if state.RuntimeType == config.RunscRuntimeType {
		// Without the original namespace, runtime root visibility cannot be proven.
		if holder == 0 {
			return fmt.Errorf("runsc recovery requires the original mount namespace; manual cleanup required")
		}
		if err := c.deleteRecoveredDelegate(ctx, state, holder); err != nil {
			return err
		}
		holder, err = findMountNamespaceHolder(procRoot, state.MountNamespace)
		if err != nil {
			return err
		}
	}
	if holder != 0 {
		if err := c.unmountRecoveredRoot(ctx, procRoot, state.MergedDir, holder); err != nil {
			return err
		}
		for _, idmapPath := range []string{state.IdmapUpperDir, state.IdmapLowerDir} {
			if idmapPath == "" {
				continue
			}
			if err := c.unmountRecoveredRoot(ctx, procRoot, idmapPath, holder); err != nil {
				return err
			}
		}
	}
	if state.RuntimeType == config.RunscRuntimeType {
		present, err := processMountPresent(procRoot, 1, state.MergedDir)
		if err != nil {
			return fmt.Errorf("inspect runsc host mount: %w", err)
		}
		if present {
			return fmt.Errorf("runsc host mount still present: %q", state.MergedDir)
		}
		for _, idmapPath := range []string{state.IdmapUpperDir, state.IdmapLowerDir} {
			if idmapPath == "" {
				continue
			}
			present, err := processMountPresent(procRoot, 1, idmapPath)
			if err != nil {
				return fmt.Errorf("inspect runsc idmap host mount: %w", err)
			}
			if present {
				return fmt.Errorf("runsc idmap host mount still present: %q", idmapPath)
			}
		}
		return nil
	}
	if holder == 0 {
		return nil
	}
	return c.deleteRecoveredDelegate(ctx, state, holder)
}

func (c NamespaceRecoveryCleaner) unmountRecoveredRoot(ctx context.Context, procRoot, merged string, holder int) error {
	present, err := processMountPresent(procRoot, holder, merged)
	if err != nil || !present {
		return err
	}
	command := c.Nsenter
	if command == "" {
		command = "nsenter"
	}
	output, err := exec.CommandContext(ctx, command, "-t", strconv.Itoa(holder), "-m", "--", "umount", merged).CombinedOutput()
	if err != nil {
		return fmt.Errorf("normal unmount in recovered namespace: %w: %s", err, strings.TrimSpace(string(output)))
	}
	present, err = processMountPresent(procRoot, holder, merged)
	if err != nil {
		return err
	}
	if present {
		return fmt.Errorf("mount_still_present: %q", merged)
	}
	return nil
}

func (c NamespaceRecoveryCleaner) deleteRecoveredDelegate(ctx context.Context, state rootfsstate.State, holder int) error {
	if state.FormatVersion == rootfsstate.FormatShimV1 || !shouldDeleteRecoveredRuntime(state) {
		return nil
	}
	if state.DelegateBinary == "" {
		return fmt.Errorf("delegate binary is unavailable for recovered cleanup")
	}
	global := runtimeGlobalArgs(state.DelegateArgs)
	if state.RuntimeType == config.RunscRuntimeType {
		var err error
		var root string
		global, root, err = runtimeargs.RunscSavedGlobal(state.DelegateArgs, state.DeleteArgs)
		if err != nil {
			return err
		}
		if root == "" {
			return fmt.Errorf("runsc recovery requires saved absolute --root for %q; manual cleanup required", state.ContainerID)
		}
	}
	args := []string{"-t", strconv.Itoa(holder), "-m", "--", state.DelegateBinary}
	args = append(args, global...)
	args = append(args, "delete", "--force", state.ContainerID)
	command := c.Nsenter
	if command == "" {
		command = "nsenter"
	}
	if output, err := exec.CommandContext(ctx, command, args...).CombinedOutput(); err != nil {
		message := strings.ToLower(string(output))
		if !strings.Contains(message, "does not exist") && !strings.Contains(message, "not found") {
			return fmt.Errorf("delete recovered runtime: %w: %s", err, strings.TrimSpace(string(output)))
		}
	}
	return nil
}

func shouldDeleteRecoveredRuntime(state rootfsstate.State) bool {
	return state.Phase == rootfsstate.PhaseCreatingRegistered ||
		state.Phase == rootfsstate.PhaseDeleting || recoverableDelegationState(state)
}

func findMountNamespaceHolder(procRoot string, inode uint64) (int, error) {
	entries, err := os.ReadDir(procRoot)
	if err != nil {
		return 0, err
	}
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 {
			continue
		}
		info, err := os.Stat(filepath.Join(procRoot, entry.Name(), "ns", "mnt"))
		if err != nil {
			continue
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if ok && stat.Ino == inode {
			return pid, nil
		}
	}
	return 0, nil
}

func processMountPresent(procRoot string, pid int, target string) (bool, error) {
	data, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "mountinfo"))
	if err != nil {
		return false, err
	}
	target = filepath.Clean(target)
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 {
			continue
		}
		mountPoint, err := decodeMountInfoPath(fields[4])
		if err != nil {
			return false, err
		}
		if filepath.Clean(mountPoint) == target {
			return true, nil
		}
	}
	return false, nil
}

func runtimeGlobalArgs(args []string) []string { return runtimeargs.Global(args) }
