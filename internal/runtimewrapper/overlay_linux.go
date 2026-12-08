//go:build linux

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

package runtimewrapper

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"github.com/containerd/containerd/mount"
	"golang.org/x/sys/unix"
)

func (SyscallOverlayMounter) MountOverlay(lower, upper, work, merged string, extraOptions []string) error {
	if lower == "" || upper == "" || work == "" || merged == "" {
		return fmt.Errorf("lower, upper, work and merged paths are required")
	}
	if err := os.MkdirAll(upper, 0o755); err != nil {
		return fmt.Errorf("create upperdir: %w", err)
	}
	if err := os.MkdirAll(work, 0o755); err != nil {
		return fmt.Errorf("create workdir: %w", err)
	}
	if err := os.MkdirAll(merged, 0o755); err != nil {
		return fmt.Errorf("create merged dir: %w", err)
	}
	options := append([]string{
		"lowerdir=" + lower,
		"upperdir=" + upper,
		"workdir=" + work,
	}, extraOptions...)
	if err := syscall.Mount("overlay", merged, "overlay", 0, strings.Join(options, ",")); err != nil {
		return fmt.Errorf("mount overlay lower=%q upper=%q work=%q merged=%q: %w", lower, upper, work, merged, err)
	}
	return nil
}

func (SyscallUnmounter) Unmount(path string) error {
	if err := syscall.Unmount(path, syscall.MNT_DETACH); err != nil && !isUnmountAlreadyClean(err) {
		return err
	}
	return nil
}

func (m *SyscallFlatOverlayMounter) Probe(upperDir string) error {
	var stat syscall.Stat_t
	if err := syscall.Stat(upperDir, &stat); err != nil {
		return fmt.Errorf("stat probe upperdir %q: %w", upperDir, err)
	}
	key := fmt.Sprintf("dev:%d", stat.Dev)
	return m.probeOnce(key, func() error {
		return probeFlatOverlayOptionsWith(mountOverlay, syscall.Unmount, filepath.Dir(upperDir))
	})
}

const secbitNoSetuidFixup = 1 << 2

func (m *SyscallFlatOverlayMounter) MountFlat(req FlatOverlayMountRequest) error {
	if err := requireSameFilesystem(req.UpperDir, req.WorkDir); err != nil {
		return err
	}
	if req.FsUID == nil && req.FsGID == nil {
		return mountFlatOverlayWith(mountOverlay, req)
	}
	return withLockedFsIdentity(req.FsUID, req.FsGID, func() error {
		return mountFlatOverlayWith(mountOverlay, req)
	})
}

func withLockedFsIdentity(fsUID, fsGID *int, fn func() error) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	origSec, err := unix.PrctlRetInt(unix.PR_GET_SECUREBITS, 0, 0, 0, 0)
	if err != nil {
		return fmt.Errorf("get securebits before flat overlay mount: %w", err)
	}
	if err := unix.Prctl(unix.PR_SET_SECUREBITS, uintptr(origSec|secbitNoSetuidFixup), 0, 0, 0); err != nil {
		return fmt.Errorf("set SECBIT_NO_SETUID_FIXUP before flat overlay mount: %w", err)
	}
	defer func() {
		_ = unix.Prctl(unix.PR_SET_SECUREBITS, uintptr(origSec), 0, 0, 0)
	}()

	if fsUID != nil {
		if err := unix.Setfsuid(*fsUID); err != nil {
			return fmt.Errorf("setfsuid(%d): %w", *fsUID, err)
		}
		defer func() { _ = unix.Setfsuid(0) }()
	}
	if fsGID != nil {
		if err := unix.Setfsgid(*fsGID); err != nil {
			return fmt.Errorf("setfsgid(%d): %w", *fsGID, err)
		}
		defer func() { _ = unix.Setfsgid(0) }()
	}
	return fn()
}

func (SyscallNormalUnmounter) UnmountNormal(path string) error {
	return normalUnmountWith(syscall.Unmount, path)
}

// Use containerd's lowerdir compaction for large GPU/AI images whose absolute
// layer paths exceed mount(2)'s one-page argument limit. It changes cwd only
// on a private OS thread, keeping the wrapper's other goroutines unaffected.
func mountOverlay(source, target, fsType, data string) error {
	m := mount.Mount{Source: source, Type: fsType, Options: strings.Split(data, ",")}
	return m.Mount(target)
}

func requireSameFilesystem(upper, work string) error {
	var upperStat syscall.Stat_t
	if err := syscall.Stat(upper, &upperStat); err != nil {
		return fmt.Errorf("stat upperdir %q: %w", upper, err)
	}
	var workStat syscall.Stat_t
	if err := syscall.Stat(work, &workStat); err != nil {
		return fmt.Errorf("stat workdir %q: %w", work, err)
	}
	if upperStat.Dev != workStat.Dev {
		return fmt.Errorf("persistent_upper_work_filesystem_mismatch: upper=%q work=%q", upper, work)
	}
	return nil
}
