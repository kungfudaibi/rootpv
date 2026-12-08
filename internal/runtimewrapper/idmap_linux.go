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
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"

	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"
)

const usernsPauseCommand = "--rootpv-userns-pause"

type IdmapMountPair struct {
	SrcDir string
	DstDir string
}

type IdmapMounter interface {
	MountIdmapped(pairs []IdmapMountPair, uidMaps, gidMaps []specs.LinuxIDMapping) error
}

type SyscallIdmapMounter struct {
	ExecutablePath func() (string, error)
}

func (m SyscallIdmapMounter) MountIdmapped(pairs []IdmapMountPair, uidMaps, gidMaps []specs.LinuxIDMapping) error {
	exeFn := m.ExecutablePath
	if exeFn == nil {
		exeFn = currentExecutablePath
	}
	exePath, err := exeFn()
	if err != nil {
		return fmt.Errorf("resolve wrapper executable for userns idmap: %w", err)
	}
	return mountIdmappedDirs(exePath, pairs, uidMaps, gidMaps)
}

func hasUserNamespaceMappings(spec *specs.Spec) bool {
	if spec == nil || spec.Linux == nil {
		return false
	}
	return len(spec.Linux.UIDMappings) > 0 || len(spec.Linux.GIDMappings) > 0
}

func runUsernsPauseIfRequested(args []string) bool {
	if len(args) == 1 && args[0] == usernsPauseCommand {
		_, _ = io.Copy(io.Discard, os.Stdin)
		return true
	}
	return false
}

func toSysProcIDMaps(in []specs.LinuxIDMapping) []syscall.SysProcIDMap {
	out := make([]syscall.SysProcIDMap, 0, len(in))
	for _, m := range in {
		out = append(out, syscall.SysProcIDMap{
			ContainerID: int(m.ContainerID),
			HostID:      int(m.HostID),
			Size:        int(m.Size),
		})
	}
	return out
}

func mountIdmappedDirs(exePath string, pairs []IdmapMountPair, uidMaps, gidMaps []specs.LinuxIDMapping) error {
	if len(pairs) == 0 {
		return fmt.Errorf("idmap_mount_invalid: at least one mount pair is required")
	}
	for _, pair := range pairs {
		if pair.SrcDir == "" || pair.DstDir == "" || !filepath.IsAbs(pair.SrcDir) || !filepath.IsAbs(pair.DstDir) {
			return fmt.Errorf("idmap_mount_invalid: src=%q dst=%q must be absolute paths", pair.SrcDir, pair.DstDir)
		}
	}
	if len(uidMaps) == 0 && len(gidMaps) == 0 {
		return fmt.Errorf("idmap_mount_invalid: empty UID and GID mappings")
	}

	cmd := exec.Command(exePath, usernsPauseCommand)
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("create userns helper pipe: %w", err)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER,
		UidMappings: toSysProcIDMaps(uidMaps),
		GidMappings: toSysProcIDMaps(gidMaps),
	}
	if err := cmd.Start(); err != nil {
		_ = stdinPipe.Close()
		return fmt.Errorf("start userns idmap helper: %w", err)
	}
	defer func() {
		_ = stdinPipe.Close()
		_ = cmd.Wait()
	}()

	nsPath := filepath.Join("/proc", strconv.Itoa(cmd.Process.Pid), "ns/user")
	usernsFd, err := unix.Open(nsPath, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open userns fd %q: %w", nsPath, err)
	}
	defer unix.Close(usernsFd)

	mounted := make([]string, 0, len(pairs))
	rollback := func(cause error) error {
		for i := len(mounted) - 1; i >= 0; i-- {
			if uErr := unix.Unmount(mounted[i], 0); uErr != nil && !isUnmountAlreadyClean(uErr) {
				cause = errors.Join(cause, fmt.Errorf("rollback unmount idmap %q: %w", mounted[i], uErr))
			}
		}
		return cause
	}

	for _, pair := range pairs {
		if err := attachIdmappedMount(pair.SrcDir, pair.DstDir, usernsFd); err != nil {
			return rollback(err)
		}
		mounted = append(mounted, pair.DstDir)
	}
	return nil
}

func attachIdmappedMount(srcDir, dstDir string, usernsFd int) error {
	treeFd, err := unix.OpenTree(unix.AT_FDCWD, srcDir, unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC)
	if err != nil {
		return fmt.Errorf("open_tree %q: %w", srcDir, err)
	}
	defer unix.Close(treeFd)

	attr := &unix.MountAttr{
		Attr_set:  unix.MOUNT_ATTR_IDMAP,
		Userns_fd: uint64(usernsFd),
	}
	if err := unix.MountSetattr(treeFd, "", unix.AT_EMPTY_PATH|unix.AT_RECURSIVE, attr); err != nil {
		return fmt.Errorf("mount_setattr idmap on %q: %w", srcDir, err)
	}
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return fmt.Errorf("mkdir idmap target %q: %w", dstDir, err)
	}
	if err := unix.MoveMount(treeFd, "", unix.AT_FDCWD, dstDir, unix.MOVE_MOUNT_F_EMPTY_PATH); err != nil {
		return fmt.Errorf("move_mount idmap %q -> %q: %w", srcDir, dstDir, err)
	}
	return nil
}

func sameDevInode(a, b string) (bool, error) {
	infoA, err := os.Lstat(a)
	if err != nil {
		return false, err
	}
	infoB, err := os.Lstat(b)
	if err != nil {
		return false, err
	}
	if infoA.Mode()&os.ModeSymlink != 0 || !infoA.IsDir() || infoB.Mode()&os.ModeSymlink != 0 || !infoB.IsDir() {
		return false, nil
	}
	stA, okA := infoA.Sys().(*syscall.Stat_t)
	stB, okB := infoB.Sys().(*syscall.Stat_t)
	if !okA || !okB {
		return false, nil
	}
	return stA.Dev == stB.Dev && stA.Ino == stB.Ino, nil
}
