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
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	specs "github.com/opencontainers/runtime-spec/specs-go"

	apiv1alpha1 "gitcode.com/openFuyao/rootpv/internal/apis/rootfs/v1alpha1"
	"gitcode.com/openFuyao/rootpv/internal/rootfs"
	"gitcode.com/openFuyao/rootpv/internal/rootfsstate"
)

type recordingIdmapMounter struct {
	calls []idmapCall
	err   error
}

type idmapCall struct {
	pairs   []IdmapMountPair
	uidMaps []specs.LinuxIDMapping
	gidMaps []specs.LinuxIDMapping
}

func (m *recordingIdmapMounter) MountIdmapped(pairs []IdmapMountPair, uidMaps, gidMaps []specs.LinuxIDMapping) error {
	m.calls = append(m.calls, idmapCall{
		pairs:   append([]IdmapMountPair(nil), pairs...),
		uidMaps: append([]specs.LinuxIDMapping(nil), uidMaps...),
		gidMaps: append([]specs.LinuxIDMapping(nil), gidMaps...),
	})
	return m.err
}

func TestRunCutoverDelegatesStatelessProbesForContainerd(t *testing.T) {
	delegateDir := t.TempDir()
	delegate := filepath.Join(delegateDir, "runc")
	if err := os.WriteFile(delegate, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	registryPath := filepath.Join(delegateDir, "registry.yaml")
	if err := os.WriteFile(registryPath, []byte("formatVersion: rootpv-runtime-adapters-v2\nadapters:\n  runc-v2:\n    sourceHandler: runc\n    rootpvHandler: persistent-rootfs-runc-v2\n    runtimeType: io.containerd.runc.v2\n    delegateBinary: "+delegate+"\n    clusterDigest: sha256:catalog\n    nodeResolvedDigest: sha256:node\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, args := range [][]string{
		{"features"},
		{"--version"},
		{"--root", "/run/runc", "--systemd-cgroup", "true", "features"},
	} {
		executor := &fakeExecutor{}
		wrapper := Wrapper{
			Config: Config{
				RuntimeProvider:        "containerd",
				RuntimeAdapterCutover:  true,
				RuntimeAdapterRegistry: registryPath,
				AllowedDelegateDirs:    []string{delegateDir},
				RuntimeRoot:            t.TempDir(),
			},
			Executor: executor,
		}
		if err := wrapper.Run(context.Background(), "/usr/local/bin/rootfs-runtime-wrapper-runc-v2", args, []string{"K=V"}); err != nil {
			t.Fatalf("Run(%v): %v", args, err)
		}
		if executor.path != delegate {
			t.Fatalf("Run(%v) delegated to %q want %q", args, executor.path, delegate)
		}
		wantArgs := append([]string{delegate}, args...)
		if !reflect.DeepEqual(executor.args, wantArgs) {
			t.Fatalf("Run(%v) args=%v want=%v", args, executor.args, wantArgs)
		}
	}
}

func TestMountInfoAcceptsContainerdEphemeralIdmappedLowerdirs(t *testing.T) {
	snapshotRoot := t.TempDir()
	source := sourceOverlayFixture(t, snapshotRoot, 2)
	target := filepath.Join(t.TempDir(), "runtime", "rootfs")

	ephemeralLowers := make([]string, len(source.LowerDirs))
	for i, apiLower := range source.LowerDirs {
		snapID := filepath.Base(filepath.Dir(apiLower))
		ephemeralLowers[i] = filepath.Join("/tmp/ovl-idmapped123456", snapID, "fs")
	}
	kernelSource := source
	kernelSource.LowerDirs = ephemeralLowers
	fixture := overlayMountInfoLine(target, kernelSource)

	got, err := inspectAndValidateSourceOverlayWith(strings.NewReader(fixture), target, source, []string{snapshotRoot}, func(_, _ string) (bool, error) {
		return false, os.ErrNotExist
	})
	if err != nil {
		t.Fatalf("inspectAndValidateSourceOverlayWith: %v", err)
	}
	if !reflect.DeepEqual(got.LowerDirs, source.LowerDirs) {
		t.Fatalf("expected api.LowerDirs preserved (%v), got %v", source.LowerDirs, got.LowerDirs)
	}

	// Mismatched snapshot ID must fail closed.
	badKernel := source
	badKernel.LowerDirs = []string{"/tmp/ovl-idmapped123456/9999/fs", ephemeralLowers[1]}
	badFixture := overlayMountInfoLine(target, badKernel)
	if _, err := inspectAndValidateSourceOverlayWith(strings.NewReader(badFixture), target, source, []string{snapshotRoot}, nil); err == nil || !strings.Contains(err.Error(), "source_mount_api_mismatch") {
		t.Fatalf("expected source_mount_api_mismatch for wrong snapID, got %v", err)
	}

	// Non-numeric /tmp/ovl-idmapped prefix must fail closed.
	badPrefix := source
	badPrefix.LowerDirs = []string{"/tmp/ovl-idmappedabc/" + filepath.Base(filepath.Dir(source.LowerDirs[0])) + "/fs", ephemeralLowers[1]}
	badPrefixFixture := overlayMountInfoLine(target, badPrefix)
	if _, err := inspectAndValidateSourceOverlayWith(strings.NewReader(badPrefixFixture), target, source, []string{snapshotRoot}, nil); err == nil || !strings.Contains(err.Error(), "source_mount_api_mismatch") {
		t.Fatalf("expected source_mount_api_mismatch for non-numeric prefix, got %v", err)
	}
}

func TestWrapperFlatUsernsIdmapLifecycleAndRollback(t *testing.T) {
	snapshotRoot := t.TempDir()
	source := sourceOverlayFixture(t, snapshotRoot, 2)
	source.Snapshotter = "overlayfs"
	source.SnapshotKey = "active-key"
	source.RootfsChainID = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	uidMaps := []specs.LinuxIDMapping{{ContainerID: 0, HostID: 655360, Size: 65536}}
	gidMaps := []specs.LinuxIDMapping{{ContainerID: 0, HostID: 655360, Size: 65536}}
	bundle := writeSpec(t, specs.Spec{
		Root: &specs.Root{Path: "rootfs", Readonly: true},
		Linux: &specs.Linux{
			UIDMappings: uidMaps,
			GIDMappings: gidMaps,
		},
		Annotations: map[string]string{
			rootfs.AnnotationEnabled:           "true",
			"io.kubernetes.cri.sandbox-uid":    "pod-uid-userns",
			"io.kubernetes.cri.container-name": "gpu",
		},
	})
	source.MountPoint = filepath.Join(bundle, "rootfs")
	mountInfoPath := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(mountInfoPath, []byte(overlayMountInfoLine(source.MountPoint, source)), 0o644); err != nil {
		t.Fatal(err)
	}

	pvcSysDiskDir := filepath.Join(t.TempDir(), "sysdisk-inst")
	upperDir := filepath.Join(pvcSysDiskDir, "upper")
	workDir := filepath.Join(pvcSysDiskDir, "work")
	metaDir := filepath.Join(pvcSysDiskDir, "meta")
	for _, path := range []string{upperDir, workDir, metaDir} {
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	runtimeRoot := filepath.Join(t.TempDir(), "runtime")
	rootfsClient := &flatLifecycleClient{
		resolveResponse: apiv1alpha1.ResolveRootfsResponse{
			Enabled:  true,
			UpperDir: upperDir,
			WorkDir:  workDir,
			MetaDir:  metaDir,
			LeaseID:  "lease-userns-1",
		},
	}
	flatMounter := &recordingFlatMounter{}
	normalUnmounter := &recordingNormalUnmounter{}
	idmapMounter := &recordingIdmapMounter{}
	supervisor := &recordingDelegateSupervisor{delegate: rootfsstate.ProcessIdentity{PID: 501, StartTime: 602}}
	order := []string{}

	wrapper := Wrapper{
		Config: Config{
			DefaultDelegateRuntime:      "/usr/bin/runc",
			RuntimeRoot:                 runtimeRoot,
			OverlayMode:                 OverlayModeFlatLowerdirs,
			ContainerdNamespace:         "k8s.io",
			AllowedOverlaySnapshotRoots: []string{snapshotRoot},
		},
		Rootfs:             rootfsClient,
		SnapshotSource:     staticSnapshotSource{source: source},
		FlatMounter:        flatMounter,
		NormalUnmounter:    normalUnmounter,
		IdmapMounter:       idmapMounter,
		UnmountVerifier:    &orderedUnmountVerifier{order: &order},
		CommandRunner:      &orderedCommandRunner{order: &order},
		DelegateSupervisor: supervisor,
		ProcessIdentity: func() (rootfsstate.ProcessIdentity, error) {
			return rootfsstate.ProcessIdentity{PID: 101, StartTime: 202}, nil
		},
		ExecutablePath: func() (string, error) {
			return "/usr/local/bin/rootfs-runtime-wrapper", nil
		},
		MountInfoPath: mountInfoPath,
		SpecStore:     FileSpecStore{},
	}

	if err := wrapper.Run(context.Background(), "rootfs-runtime-wrapper", []string{"create", "--bundle", bundle, "cid-userns"}, nil); err != nil {
		t.Fatalf("create: %v", err)
	}
	wantUpperDir := filepath.Join(runtimeRoot, "cid-userns", "idmap-pvc")
	wantLowerDir := filepath.Join(runtimeRoot, "cid-userns", "idmap-snaps")
	wantSnapRoot := filepath.Dir(filepath.Dir(source.LowerDirs[0]))
	wantPairs := []IdmapMountPair{
		{SrcDir: pvcSysDiskDir, DstDir: wantUpperDir},
		{SrcDir: wantSnapRoot, DstDir: wantLowerDir},
	}
	if len(idmapMounter.calls) != 1 || !reflect.DeepEqual(idmapMounter.calls[0].pairs, wantPairs) {
		t.Fatalf("unexpected idmap calls: %+v want pairs=%+v", idmapMounter.calls, wantPairs)
	}
	if flatMounter.fsUID == nil || *flatMounter.fsUID != 655360 || flatMounter.fsGID == nil || *flatMounter.fsGID != 655360 {
		t.Fatalf("expected FsUID=655360 FsGID=655360, got %v %v", flatMounter.fsUID, flatMounter.fsGID)
	}
	if flatMounter.upper != filepath.Join(wantUpperDir, "upper") || flatMounter.work != filepath.Join(wantUpperDir, "work") {
		t.Fatalf("expected idmapped upper/work under %q, got upper=%q work=%q", wantUpperDir, flatMounter.upper, flatMounter.work)
	}
	for _, ld := range flatMounter.lowerDirs {
		if !strings.HasPrefix(ld, wantLowerDir+"/") {
			t.Fatalf("expected idmapped lowerdir under %q, got %q", wantLowerDir, ld)
		}
	}
	state := readState(t, runtimeRoot, "cid-userns")
	if state.IdmapUpperDir != wantUpperDir || state.IdmapLowerDir != wantLowerDir {
		t.Fatalf("unexpected state idmap dirs: upper=%q lower=%q", state.IdmapUpperDir, state.IdmapLowerDir)
	}

	if err := wrapper.Run(context.Background(), "rootfs-runtime-wrapper", []string{"delete", "cid-userns"}, nil); err != nil {
		t.Fatalf("delete: %v", err)
	}
	wantUnmounts := []string{filepath.Join(runtimeRoot, "cid-userns", "merged"), wantUpperDir, wantLowerDir}
	if !reflect.DeepEqual(normalUnmounter.paths, wantUnmounts) {
		t.Fatalf("expected unmounts %v got %v", wantUnmounts, normalUnmounter.paths)
	}

	// Verify rollback unmounts merged, idmap-pvc, idmap-snaps when MountFlat fails.
	wrapper.FlatMounter = &recordingFlatMounter{mountErr: errors.New("overlay fail")}
	normalUnmounterFail := &recordingNormalUnmounter{}
	wrapper.NormalUnmounter = normalUnmounterFail
	bundle2 := writeSpec(t, specs.Spec{
		Root:  &specs.Root{Path: "rootfs", Readonly: true},
		Linux: &specs.Linux{UIDMappings: uidMaps, GIDMappings: gidMaps},
		Annotations: map[string]string{
			rootfs.AnnotationEnabled:           "true",
			"io.kubernetes.cri.sandbox-uid":    "pod-uid-userns-2",
			"io.kubernetes.cri.container-name": "gpu",
		},
	})
	source2 := source
	source2.MountPoint = filepath.Join(bundle2, "rootfs")
	mountInfo2 := filepath.Join(t.TempDir(), "mountinfo2")
	if err := os.WriteFile(mountInfo2, []byte(overlayMountInfoLine(source2.MountPoint, source2)), 0o644); err != nil {
		t.Fatal(err)
	}
	wrapper.SnapshotSource = staticSnapshotSource{source: source2}
	wrapper.MountInfoPath = mountInfo2
	if err := wrapper.Run(context.Background(), "rootfs-runtime-wrapper", []string{"create", "--bundle", bundle2, "cid-userns-fail"}, nil); err == nil {
		t.Fatalf("expected create to fail when MountFlat fails")
	}
	wantRollbackUnmounts := []string{
		filepath.Join(runtimeRoot, "cid-userns-fail", "merged"),
		filepath.Join(runtimeRoot, "cid-userns-fail", "idmap-pvc"),
		filepath.Join(runtimeRoot, "cid-userns-fail", "idmap-snaps"),
	}
	if !reflect.DeepEqual(normalUnmounterFail.paths, wantRollbackUnmounts) {
		t.Fatalf("expected rollback unmounts %v got %v", wantRollbackUnmounts, normalUnmounterFail.paths)
	}
}
