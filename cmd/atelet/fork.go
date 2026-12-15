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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"go.ate.dev/substrate/cmd/atelet/internal/apivalidation"
	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/cmd/atelet/internal/snapshottracker"
	"go.ate.dev/substrate/cmd/atelet/internal/sparsefile"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// lockActorPair acquires per-actor locks for two distinct actors in
// deterministic UID order so concurrent cross-forks cannot deadlock.
func (s *Atelet) lockActorPair(ctx context.Context, uidA, uidB string) (func(), error) {
	first, second := uidA, uidB
	if first > second {
		first, second = second, first
	}
	unlockFirst, err := s.lockActor(ctx, first)
	if err != nil {
		return nil, err
	}
	unlockSecond, err := s.lockActor(ctx, second)
	if err != nil {
		unlockFirst()
		return nil, err
	}
	return func() {
		unlockSecond()
		unlockFirst()
	}, nil
}

// holdForkSnapshots keeps background detaches from removing either actor's files.
func (s *Atelet) holdForkSnapshots(ctx context.Context, sourceUID, targetUID string) (func(), error) {
	endSource, err := s.snapshots.BeginSnapshotRead(ctx, sourceUID)
	if err != nil {
		return nil, err
	}
	endTarget, err := s.snapshots.BeginSnapshotRead(ctx, targetUID)
	if err != nil {
		endSource()
		return nil, err
	}
	return func() {
		endTarget()
		endSource()
	}, nil
}

// ForkSnapshot materializes a target branch actor's snapshot from either a
// live running actor (via a leave_running worker checkpoint) or a suspended
// actor's local snapshot on this node.
func (s *Atelet) ForkSnapshot(ctx context.Context, req *ateletpb.ForkSnapshotRequest) (_ *ateletpb.ForkSnapshotResponse, err error) {
	if errs := apivalidation.ValidateForkSnapshotRequest(ctx, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}

	sourceUID := req.GetSourceActorUid()
	targetUID := req.GetTargetActorUid()

	unlockBoth, err := s.lockActorPair(ctx, sourceUID, targetUID)
	if err != nil {
		return nil, err
	}
	defer unlockBoth()

	endSnapshots, err := s.holdForkSnapshots(ctx, sourceUID, targetUID)
	if err != nil {
		return nil, err
	}
	defer endSnapshots()

	defer func() {
		if len(s.snapshots.LocalSnapshotsToKeep(targetUID)) == 0 {
			_ = os.RemoveAll(ateletpath.ActorSnapshotPath(targetUID))
		}
	}()

	var state *ateletpb.ActorSnapshotState
	if req.GetSourceWorkerPodUid() != "" {
		state, err = s.forkFromRunningActorLocked(ctx, req)
	} else {
		state, err = s.forkFromSuspendedLocalLocked(ctx, req)
	}
	if err != nil {
		return nil, err
	}
	return &ateletpb.ForkSnapshotResponse{State: state}, nil
}

func (s *Atelet) forkFromSuspendedLocalLocked(ctx context.Context, req *ateletpb.ForkSnapshotRequest) (*ateletpb.ActorSnapshotState, error) {
	sourceUID := req.GetSourceActorUid()
	sourceSnapUUID := req.GetSourceSnapshotUuid()
	targetUID := req.GetTargetActorUid()
	targetSnap := req.GetTargetSnapshot()

	srcDir := ateletpath.LocalSnapshotDir(sourceUID, sourceSnapUUID)
	srcRec, err := readLocalSnapshot(srcDir, s.bootID)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, errUnusableLocalSnapshot) {
		return nil, apierror.NotFound("source actor %q has no usable local snapshot %q: %w",
			sourceUID, sourceSnapUUID, err)
	}
	if err != nil {
		return nil, fmt.Errorf("while reading source local snapshot: %w", err)
	}

	srcRoot, err := os.OpenRoot(srcDir)
	if err != nil {
		return nil, wrapFileSystemErr("while opening source local snapshot directory", err)
	}
	defer srcRoot.Close()

	targetSnapshotRoot := ateletpath.ActorSnapshotPath(targetUID)
	if err := os.MkdirAll(targetSnapshotRoot, 0o700); err != nil {
		return nil, wrapFileSystemErr("while creating target actor snapshot directory", err)
	}
	targetRoot, err := os.OpenRoot(targetSnapshotRoot)
	if err != nil {
		return nil, wrapFileSystemErr("while opening target actor snapshot directory", err)
	}
	defer targetRoot.Close()

	stageRel := ".fork-staged-" + targetSnap.GetSnapshotUuid()
	if err := targetRoot.RemoveAll(stageRel); err != nil {
		return nil, wrapFileSystemErr("while clearing target fork staging directory", err)
	}
	defer func() {
		_ = targetRoot.RemoveAll(stageRel)
	}()
	if err := targetRoot.MkdirAll(stageRel, 0o700); err != nil {
		return nil, wrapFileSystemErr("while creating target fork staging directory", err)
	}

	stageRoot, err := targetRoot.OpenRoot(stageRel)
	if err != nil {
		return nil, wrapFileSystemErr("while opening target fork staging directory", err)
	}
	defer stageRoot.Close()

	for _, relName := range srcRec.SnapshotFiles {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if dir := filepath.Dir(relName); dir != "." {
			if err := stageRoot.MkdirAll(dir, 0o700); err != nil {
				return nil, wrapFileSystemErr("while creating parent directory in fork staging", err)
			}
		}
		if _, err := sparsefile.CloneInRoot(srcRoot, relName, stageRoot, relName); err != nil {
			return nil, fmt.Errorf("while cloning snapshot file %q: %w", relName, err)
		}
	}

	childRec := *srcRec
	childRec.Atespace = req.GetAtespace()
	childRec.ActorName = req.GetTargetActorName()
	childRec.ActorUID = targetUID
	childRec.BootID = s.bootID

	requiredCaps := sourceSnapshotCapabilities(s.snapshots.State(sourceUID), sourceSnapUUID)

	return s.commitTargetForkStageLocked(
		ctx,
		req.GetAtespace(),
		req.GetTargetActorName(),
		targetUID,
		targetSnap,
		targetRoot,
		stageRel,
		filepath.Join(targetSnapshotRoot, stageRel),
		&childRec,
		requiredCaps,
		req.GetUploadConfig().GetMode(),
	)
}

func (s *Atelet) forkFromRunningActorLocked(ctx context.Context, req *ateletpb.ForkSnapshotRequest) (*ateletpb.ActorSnapshotState, error) {
	sourceUID := req.GetSourceActorUid()
	targetUID := req.GetTargetActorUid()
	targetSnap := req.GetTargetSnapshot()

	sandboxRec, err := readSandboxRecord(sourceUID)
	if err != nil {
		return nil, fmt.Errorf("while reading running source actor sandbox record: %w", err)
	}
	assetPaths, err := s.ensureSandboxAssets(ctx, sandboxRec, ateletpath.SandboxAssetsDir(sourceUID))
	if err != nil {
		return nil, err
	}
	client, err := s.dialWorker(ctx, req.GetSourceWorkerPodUid())
	if err != nil {
		return nil, err
	}
	spec, err := buildWorkerWorkloadSpec(req.GetSourceSpec(), nil)
	if err != nil {
		return nil, apierror.InvalidArgument("invalid source workload spec: %v", err)
	}

	targetSnapshotRoot := ateletpath.ActorSnapshotPath(targetUID)
	if err := os.MkdirAll(targetSnapshotRoot, 0o700); err != nil {
		return nil, wrapFileSystemErr("while creating target actor snapshot directory", err)
	}
	targetRoot, err := os.OpenRoot(targetSnapshotRoot)
	if err != nil {
		return nil, wrapFileSystemErr("while opening target actor snapshot directory", err)
	}
	defer targetRoot.Close()

	workRel := ".live-fork-work-" + targetSnap.GetSnapshotUuid()
	if err := targetRoot.RemoveAll(workRel); err != nil {
		return nil, wrapFileSystemErr("while clearing live fork work directory", err)
	}
	defer func() {
		_ = targetRoot.RemoveAll(workRel)
	}()
	if err := targetRoot.MkdirAll(workRel, 0o700); err != nil {
		return nil, wrapFileSystemErr("while creating live fork work directory", err)
	}

	// Write into workRel rather than the running source actor's CheckpointStateDir
	// and pass LeaveRunning=true so the source sandbox stays alive untouched.
	actorDirs := ateletpath.ActorDirs(sourceUID)
	actorDirs.CheckpointDir = filepath.Join(targetSnapshotRoot, workRel)

	resp, err := client.CheckpointWorkload(ctx, &ateworkerpb.CheckpointWorkloadRequest{
		Atespace:              req.GetAtespace(),
		ActorName:             req.GetSourceActorName(),
		ActorUid:              sourceUID,
		ActorTemplateAtespace: req.GetActorTemplateAtespace(),
		ActorTemplateName:     req.GetActorTemplateName(),
		RunscPath:             runscPathFor(assetPaths),
		Spec:                  spec,
		Fidelity:              toWorkerFidelity(targetSnap.GetFidelity()),
		ActorDirs:             actorDirs,
		LeaveRunning:          true,
	})
	if err != nil {
		return nil, workerCallError("CheckpointWorkload", err)
	}

	files, dataFiles, err := checkpointSnapshotFiles(resp, targetSnap.GetFidelity() != ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES)
	if err != nil {
		return nil, err
	}

	stageRel := ".live-fork-staged-" + targetSnap.GetSnapshotUuid()
	if err := targetRoot.RemoveAll(stageRel); err != nil {
		return nil, wrapFileSystemErr("while clearing live fork staging directory", err)
	}
	defer func() {
		_ = targetRoot.RemoveAll(stageRel)
	}()
	if err := targetRoot.MkdirAll(stageRel, 0o700); err != nil {
		return nil, wrapFileSystemErr("while creating live fork staging directory", err)
	}

	// Stage only regular files reported by the worker through targetRoot so
	// symlinks cannot escape and unlisted files are discarded.
	for _, fileName := range files {
		src := filepath.Join(workRel, fileName)
		dst := filepath.Join(stageRel, fileName)
		info, err := targetRoot.Lstat(src)
		if err != nil {
			return nil, fmt.Errorf("while inspecting live checkpoint file %s: %w", fileName, err)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("live checkpoint file %s is not a regular file", fileName)
		}
		if err := targetRoot.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			return nil, wrapFileSystemErr("while creating parent directory in live fork staging", err)
		}
		if err := targetRoot.Link(src, dst); err != nil {
			return nil, fmt.Errorf("while linking live checkpoint file %s: %w", fileName, err)
		}
	}

	childRec := *sandboxRec
	childRec.SnapshotFiles = files
	childRec.DataSnapshotFiles = dataFiles
	childRec.Atespace = req.GetAtespace()
	childRec.ActorName = req.GetTargetActorName()
	childRec.ActorUID = targetUID
	childRec.ActorTemplateAtespace = req.GetActorTemplateAtespace()
	childRec.ActorTemplateName = req.GetActorTemplateName()
	childRec.Fidelity = ateattr.SnapshotFidelityValue(targetSnap.GetFidelity())
	childRec.BootID = s.bootID

	return s.commitTargetForkStageLocked(
		ctx,
		req.GetAtespace(),
		req.GetTargetActorName(),
		targetUID,
		targetSnap,
		targetRoot,
		stageRel,
		filepath.Join(targetSnapshotRoot, stageRel),
		&childRec,
		resp.GetCapabilities().GetRequired(),
		req.GetUploadConfig().GetMode(),
	)
}

func (s *Atelet) commitTargetForkStageLocked(
	ctx context.Context,
	atespace, targetName, targetUID string,
	targetSnap *ateletpb.Snapshot,
	targetRoot *os.Root,
	stageRel, stageHostDir string,
	childRec *sandboxAssetsRecord,
	requiredCaps []string,
	uploadMode ateletpb.UploadMode,
) (*ateletpb.ActorSnapshotState, error) {
	switch uploadMode {
	case ateletpb.UploadMode_UPLOAD_MODE_DEFERRED:
		manifestBytes, err := json.Marshal(childRec)
		if err != nil {
			return nil, fmt.Errorf("while marshaling forked snapshot manifest: %w", err)
		}
		if err := targetRoot.WriteFile(filepath.Join(stageRel, sandboxManifestName), manifestBytes, 0o600); err != nil {
			return nil, wrapFileSystemErr("while writing forked snapshot manifest", err)
		}
		localRel, err := filepath.Rel(targetRoot.Name(), ateletpath.LocalSnapshotDir(targetUID, targetSnap.GetSnapshotUuid()))
		if err != nil {
			return nil, err
		}
		if err := targetRoot.MkdirAll(filepath.Dir(localRel), 0o700); err != nil {
			return nil, wrapFileSystemErr("while creating target local checkpoint directory", err)
		}
		if err := targetRoot.RemoveAll(localRel); err != nil {
			return nil, wrapFileSystemErr("while removing stale target local snapshot", err)
		}
		if err := targetRoot.Rename(stageRel, localRel); err != nil {
			return nil, wrapFileSystemErr("while committing forked local snapshot", err)
		}
		if err := os.MkdirAll(ateletpath.ActorPath(targetUID), 0o700); err != nil {
			return nil, wrapFileSystemErr("while creating target actor directory", err)
		}
		snapRef := snapshottracker.SnapshotRef{
			Snapshot:             targetSnap,
			CommitTime:           time.Now(),
			Actor:                resources.ActorRef{Atespace: atespace, Name: targetName},
			RequiredCapabilities: slices.Clone(requiredCaps),
		}
		return s.snapshots.CommitLocal(targetUID, snapRef), nil

	case ateletpb.UploadMode_UPLOAD_MODE_IMMEDIATE:
		uri, err := resources.ParseSnapshotURI(targetSnap.GetObject().GetSnapshotUri())
		if err != nil {
			return nil, apierror.InvalidArgument("%v", err)
		}
		targetActor := actorRef{atespace: atespace, name: targetName, uid: targetUID}
		if err := s.uploadSnapshot(ctx, targetActor, uri, stageHostDir, childRec, grpc.WaitForReady(true)); err != nil {
			return nil, fmt.Errorf("while uploading forked snapshot: %w", err)
		}
		report := &ateletpb.SnapshotReport{
			Snapshot:            proto.CloneOf(targetSnap),
			DurableCompleteTime: timestamppb.New(time.Now()),
		}
		if len(requiredCaps) > 0 {
			report.Capabilities = &ateletpb.SnapshotCapabilities{Required: slices.Clone(requiredCaps)}
		}
		return &ateletpb.ActorSnapshotState{LatestDurable: report}, nil

	default:
		return nil, apierror.InvalidArgument("unsupported upload mode: %v", uploadMode)
	}
}

func sourceSnapshotCapabilities(state *ateletpb.ActorSnapshotState, snapshotUUID string) []string {
	for _, rep := range []*ateletpb.SnapshotReport{state.GetLatestLocal(), state.GetLatestDurable()} {
		if rep.GetSnapshot().GetSnapshotUuid() == snapshotUUID {
			return slices.Clone(rep.GetCapabilities().GetRequired())
		}
	}
	return nil
}
