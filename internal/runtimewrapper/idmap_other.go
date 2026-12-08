//go:build !linux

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

	specs "github.com/opencontainers/runtime-spec/specs-go"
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

func (SyscallIdmapMounter) MountIdmapped(pairs []IdmapMountPair, uidMaps, gidMaps []specs.LinuxIDMapping) error {
	return fmt.Errorf("userns idmap mount is only supported on linux")
}

func hasUserNamespaceMappings(spec *specs.Spec) bool {
	if spec == nil || spec.Linux == nil {
		return false
	}
	return len(spec.Linux.UIDMappings) > 0 || len(spec.Linux.GIDMappings) > 0
}

func runUsernsPauseIfRequested(args []string) bool {
	return len(args) == 1 && args[0] == usernsPauseCommand
}

func sameDevInode(a, b string) (bool, error) {
	return false, fmt.Errorf("sameDevInode is only supported on linux")
}
