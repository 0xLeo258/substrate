// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"google.golang.org/grpc/codes"
)

func TestForkSnapshot_FromSuspendedLocalOneToManyZeroObjectStore(t *testing.T) {
	a := runPluginActor(t)
	wantCaps := []string{"actor-ipv6"}
	a.worker.checkpointCapabilities = &ateworkerpb.SnapshotCapabilities{Required: wantCaps}

	parentSnap := a.snapshot("parent-snap-1", 1)
	if _, err := a.checkpoint(t, parentSnap, ateletpb.UploadMode_UPLOAD_MODE_DEFERRED); err != nil {
		t.Fatalf("parent Checkpoint: %v", err)
	}
	if keys := a.store.keys(); len(keys) != 0 {
		t.Fatalf("unexpected object store writes before fork: %v", keys)
	}

	branchUIDs := []string{
		"11111111-89ab-cdef-0123-456789abcdef",
		"22222222-89ab-cdef-0123-456789abcdef",
		"33333333-89ab-cdef-0123-456789abcdef",
		"44444444-89ab-cdef-0123-456789abcdef",
	}

	for i, childUID := range branchUIDs {
		childName := fmt.Sprintf("branch-%d", i)
		childSnapName := fmt.Sprintf("fork-snap-%d", i)
		childSnap := lifecycleSnapshot(childUID, childSnapName, 1, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY)

		resp, err := a.s.ForkSnapshot(t.Context(), &ateletpb.ForkSnapshotRequest{
			Atespace:              "ate-demo",
			SourceActorName:       "counter",
			SourceActorUid:        pluginActorUID,
			SourceSnapshotUuid:    parentSnap.GetSnapshotUuid(),
			ActorTemplateAtespace: "default",
			ActorTemplateName:     "counter",
			TargetActorName:       childName,
			TargetActorUid:        childUID,
			TargetSnapshot:        childSnap,
			UploadConfig:          &ateletpb.UploadConfig{Mode: ateletpb.UploadMode_UPLOAD_MODE_DEFERRED},
		})
		if err != nil {
			t.Fatalf("ForkSnapshot(%s): %v", childName, err)
		}
		if got := resp.GetState().GetLatestLocal().GetSnapshot().GetSnapshotUuid(); got != childSnapName {
			t.Fatalf("committed local snapshot = %q, want %q", got, childSnapName)
		}
		if got := resp.GetState().GetLatestLocal().GetCapabilities().GetRequired(); !slices.Equal(got, wantCaps) {
			t.Fatalf("committed local capabilities = %v, want %v", got, wantCaps)
		}
		if _, err := os.Stat(ateletpath.ActorSnapshotStateFile(childUID)); err != nil {
			t.Fatalf("persisted snapshot-state.json missing for forked branch %s: %v", childName, err)
		}

		if _, err := a.s.Restore(t.Context(), &ateletpb.RestoreRequest{
			Atespace:              "ate-demo",
			ActorName:             childName,
			ActorUid:              childUID,
			ActorTemplateAtespace: "default",
			ActorTemplateName:     "counter",
			WorkerPodUid:          pluginWorkerPodUID,
			SandboxRuntime:        runtimeFor(t, a.rec),
			Spec:                  a.spec,
			Snapshot:              childSnap,
		}); err != nil {
			t.Fatalf("Restore(%s) from forked local snapshot: %v", childName, err)
		}
	}

	if keys := a.store.keys(); len(keys) != 0 {
		t.Fatalf("deferred ForkSnapshot + Restore wrote to object store: %v", keys)
	}

	branch0Img := filepath.Join(ateletpath.LocalSnapshotDir(branchUIDs[0], "fork-snap-0"), "checkpoint.img")
	f, err := os.OpenFile(branch0Img, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile branch0Img: %v", err)
	}
	if _, err := f.WriteAt([]byte("mutated-child"), 0); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt branch0Img: %v", err)
	}
	_ = f.Close()

	parentImg := filepath.Join(ateletpath.LocalSnapshotDir(pluginActorUID, parentSnap.GetSnapshotUuid()), "checkpoint.img")
	gotParent, err := os.ReadFile(parentImg)
	if err != nil {
		t.Fatalf("ReadFile parentImg: %v", err)
	}
	if string(gotParent) != "guest-memory" {
		t.Fatalf("parent snapshot corrupted by branch mutation: got %q, want %q", gotParent, "guest-memory")
	}
}

func TestForkSnapshot_ImmediateUploadLeavesNoLocalTargetState(t *testing.T) {
	a := runPluginActor(t)
	childUID := "dddddddd-89ab-cdef-0123-456789abcdef"
	childSnap := lifecycleSnapshot(childUID, "overflow-snap-1", 1, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY)

	resp, err := a.s.ForkSnapshot(t.Context(), &ateletpb.ForkSnapshotRequest{
		Atespace:              "ate-demo",
		SourceActorName:       "counter",
		SourceActorUid:        pluginActorUID,
		SourceWorkerPodUid:    pluginWorkerPodUID,
		SourceSpec:            a.spec,
		ActorTemplateAtespace: "default",
		ActorTemplateName:     "counter",
		TargetActorName:       "overflow-branch",
		TargetActorUid:        childUID,
		TargetSnapshot:        childSnap,
		UploadConfig:          &ateletpb.UploadConfig{Mode: ateletpb.UploadMode_UPLOAD_MODE_IMMEDIATE},
	})
	if err != nil {
		t.Fatalf("ForkSnapshot(IMMEDIATE): %v", err)
	}
	if resp.GetState().GetLatestDurable().GetSnapshot().GetSnapshotUuid() != "overflow-snap-1" {
		t.Fatalf("LatestDurable = %v, want overflow-snap-1", resp.GetState().GetLatestDurable())
	}
	if resp.GetState().GetLatestLocal() != nil {
		t.Fatalf("LatestLocal = %v, want nil on overflow immediate upload", resp.GetState().GetLatestLocal())
	}
	if _, err := os.Stat(ateletpath.ActorSnapshotPath(childUID)); !os.IsNotExist(err) {
		t.Errorf("target snapshot dir exists on overflow source node: %v", err)
	}
	if _, err := os.Stat(ateletpath.ActorSnapshotStateFile(childUID)); !os.IsNotExist(err) {
		t.Errorf("target snapshot-state.json exists on overflow source node: %v", err)
	}
}

func TestForkSnapshot_ConcurrentCrossForkDeadlockFree(t *testing.T) {
	a := runPluginActor(t)
	snapA := a.snapshot("snap-a", 1)
	if _, err := a.checkpoint(t, snapA, ateletpb.UploadMode_UPLOAD_MODE_DEFERRED); err != nil {
		t.Fatalf("Checkpoint A: %v", err)
	}

	uidB := "bbbbbbbb-89ab-cdef-0123-456789abcdef"
	snapB := lifecycleSnapshot(uidB, "snap-b", 1, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY)
	if _, err := a.s.ForkSnapshot(t.Context(), &ateletpb.ForkSnapshotRequest{
		Atespace:           "ate-demo",
		SourceActorName:    "counter",
		SourceActorUid:     pluginActorUID,
		SourceSnapshotUuid: snapA.GetSnapshotUuid(),
		TargetActorName:    "actor-b",
		TargetActorUid:     uidB,
		TargetSnapshot:     snapB,
		UploadConfig:       &ateletpb.UploadConfig{Mode: ateletpb.UploadMode_UPLOAD_MODE_DEFERRED},
	}); err != nil {
		t.Fatalf("seed ForkSnapshot B: %v", err)
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(2)
		go func(iter int) {
			defer wg.Done()
			dst := lifecycleSnapshot(uidB, fmt.Sprintf("snap-b-%d", iter), int32(iter+2), ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY)
			if _, err := a.s.ForkSnapshot(t.Context(), &ateletpb.ForkSnapshotRequest{
				Atespace:           "ate-demo",
				SourceActorName:    "counter",
				SourceActorUid:     pluginActorUID,
				SourceSnapshotUuid: snapA.GetSnapshotUuid(),
				TargetActorName:    "actor-b",
				TargetActorUid:     uidB,
				TargetSnapshot:     dst,
				UploadConfig:       &ateletpb.UploadConfig{Mode: ateletpb.UploadMode_UPLOAD_MODE_DEFERRED},
			}); err != nil {
				t.Errorf("A->B fork %d: %v", iter, err)
			}
		}(i)
		go func(iter int) {
			defer wg.Done()
			dst := lifecycleSnapshot(pluginActorUID, fmt.Sprintf("snap-a-%d", iter), int32(iter+2), ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY)
			if _, err := a.s.ForkSnapshot(t.Context(), &ateletpb.ForkSnapshotRequest{
				Atespace:           "ate-demo",
				SourceActorName:    "actor-b",
				SourceActorUid:     uidB,
				SourceSnapshotUuid: snapB.GetSnapshotUuid(),
				TargetActorName:    "counter",
				TargetActorUid:     pluginActorUID,
				TargetSnapshot:     dst,
				UploadConfig:       &ateletpb.UploadConfig{Mode: ateletpb.UploadMode_UPLOAD_MODE_DEFERRED},
			}); err != nil {
				t.Errorf("B->A fork %d: %v", iter, err)
			}
		}(i)
	}
	wg.Wait()
}

func TestForkSnapshot_ValidationAndMissingSource(t *testing.T) {
	a := runPluginActor(t)
	snap := a.snapshot("snap-1", 1)

	_, err := a.s.ForkSnapshot(t.Context(), &ateletpb.ForkSnapshotRequest{
		Atespace:           "ate-demo",
		SourceActorName:    "counter",
		SourceActorUid:     pluginActorUID,
		SourceSnapshotUuid: "snap-1",
		TargetActorName:    "self",
		TargetActorUid:     pluginActorUID,
		TargetSnapshot:     snap,
		UploadConfig:       &ateletpb.UploadConfig{Mode: ateletpb.UploadMode_UPLOAD_MODE_DEFERRED},
	})
	if got := apierror.Code(err); got != codes.InvalidArgument {
		t.Fatalf("self-fork code = %v, want InvalidArgument (err=%v)", got, err)
	}

	otherUID := "99999999-89ab-cdef-0123-456789abcdef"
	_, err = a.s.ForkSnapshot(t.Context(), &ateletpb.ForkSnapshotRequest{
		Atespace:           "ate-demo",
		SourceActorName:    "counter",
		SourceActorUid:     pluginActorUID,
		SourceSnapshotUuid: "missing-snap",
		TargetActorName:    "other",
		TargetActorUid:     otherUID,
		TargetSnapshot:     lifecycleSnapshot(otherUID, "dst-snap", 1, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY),
		UploadConfig:       &ateletpb.UploadConfig{Mode: ateletpb.UploadMode_UPLOAD_MODE_DEFERRED},
	})
	if got := apierror.Code(err); got != codes.NotFound {
		t.Fatalf("missing source code = %v, want NotFound (err=%v)", got, err)
	}
	if _, statErr := os.Stat(ateletpath.ActorSnapshotPath(otherUID)); !os.IsNotExist(statErr) {
		t.Errorf("failed ForkSnapshot left target snapshot dir behind: %v", statErr)
	}
}

func TestForkSnapshot_FromLiveRunningParentLeavesParentRunning(t *testing.T) {
	a := runPluginActor(t)
	a.worker.stopsWorkload = true

	childUID := "cccccccc-89ab-cdef-0123-456789abcdef"
	childSnap := lifecycleSnapshot(childUID, "live-fork-snap-1", 1, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY)

	resp, err := a.s.ForkSnapshot(t.Context(), &ateletpb.ForkSnapshotRequest{
		Atespace:              "ate-demo",
		SourceActorName:       "counter",
		SourceActorUid:        pluginActorUID,
		SourceWorkerPodUid:    pluginWorkerPodUID,
		SourceSpec:            a.spec,
		ActorTemplateAtespace: "default",
		ActorTemplateName:     "counter",
		TargetActorName:       "live-branch-0",
		TargetActorUid:        childUID,
		TargetSnapshot:        childSnap,
		UploadConfig:          &ateletpb.UploadConfig{Mode: ateletpb.UploadMode_UPLOAD_MODE_DEFERRED},
	})
	if err != nil {
		t.Fatalf("ForkSnapshot from live running parent: %v", err)
	}
	if got := resp.GetState().GetLatestLocal().GetSnapshot().GetSnapshotUuid(); got != "live-fork-snap-1" {
		t.Fatalf("ForkSnapshot LatestLocal = %q, want live-fork-snap-1", got)
	}
	if a.worker.stoppedBy() != nil {
		t.Fatal("live ForkSnapshot stopped the running parent workload")
	}
	if keys := a.store.keys(); len(keys) != 0 {
		t.Fatalf("live deferred ForkSnapshot uploaded to object store: %v", keys)
	}

	if _, err := a.s.Restore(t.Context(), &ateletpb.RestoreRequest{
		Atespace:              "ate-demo",
		ActorName:             "live-branch-0",
		ActorUid:              childUID,
		ActorTemplateAtespace: "default",
		ActorTemplateName:     "counter",
		WorkerPodUid:          pluginWorkerPodUID,
		SandboxRuntime:        runtimeFor(t, a.rec),
		Spec:                  a.spec,
		Snapshot:              childSnap,
	}); err != nil {
		t.Fatalf("Restore child after live ForkSnapshot: %v", err)
	}
}
