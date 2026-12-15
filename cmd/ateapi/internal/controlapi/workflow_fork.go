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

package controlapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/scheduling"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// ForkActor forks a RUNNING or SUSPENDED source actor into a new independent
// branch actor.
func (w *ActorWorkflow) ForkActor(
	ctx context.Context,
	sourceRef resources.ActorRef,
	precondition store.Precondition,
	inActor *ateapi.Actor,
	suspend bool,
) (_ *ateapi.Actor, err error) {
	ctx = preview.ContextWithOptIn(ctx)
	start := time.Now()
	var createdBranch *ateapi.Actor
	defer func() {
		w.instruments.recordLifecycleOp(ctx, ateattr.OperationFork, start, err,
			lifecycleOpAttrs(createdBranch, "", "")...)
	}()

	targetRef := resources.ActorRefFromActor(inActor)

	// Hold the source actor's lease while inspecting and cloning its state so
	// concurrent Suspend, Delete, or Revert calls cannot race the capture.
	leaseCtx, sourceLease, err := w.acquireActorLease(ctx, sourceRef)
	if err != nil {
		return nil, err
	}
	sourceLeaseClosed := false
	closeSourceLease := func() {
		if !sourceLeaseClosed {
			sourceLeaseClosed = true
			sourceLease.Close()
		}
	}
	defer closeSourceLease()

	sourceActor, actorTemplate, err := w.loadSourceActorForFork(leaseCtx, sourceRef, precondition, inActor)
	if err != nil {
		return nil, err
	}

	// Hold the branch actor's lease until its initial snapshot is recorded.
	leaseCtx, targetLease, err := w.acquireActorLease(leaseCtx, targetRef)
	if err != nil {
		return nil, err
	}
	targetLeaseClosed := false
	closeTargetLease := func() {
		if !targetLeaseClosed {
			targetLeaseClosed = true
			targetLease.Close()
		}
	}
	defer closeTargetLease()

	if _, err := w.store.GetActor(leaseCtx, targetRef); err == nil {
		return nil, apierror.AlreadyExists("Actor %s already exists", targetRef.Name)
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, fmt.Errorf("while checking target actor %s: %w", targetRef, err)
	}

	plan, err := w.planForkSnapshot(leaseCtx, sourceRef, sourceActor, actorTemplate, inActor, suspend)
	if err != nil {
		return nil, err
	}

	outActor := proto.CloneOf(inActor)
	outActor.Status = &ateapi.ActorStatus{
		State:        ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		AssignedNode: plan.initialAssignedNode,
	}
	if plan.borrowedTagSnapshot != nil {
		outActor.Status.LastAssignedGeneration = 1
		outActor.Status.Snapshots = []*ateapi.Snapshot{plan.borrowedTagSnapshot}
	}
	if errs := apivalidation.ValidateActorUpdate(leaseCtx, w.gates, field.NewPath("actor"), outActor, inActor, true); len(errs) > 0 {
		return nil, resources.ToInternalError(errs)
	}

	creator := w.actorCreator
	if creator == nil {
		creator = w.store
	}
	storedBranch, err := creator.CreateActor(leaseCtx, outActor)
	if err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, apierror.AlreadyExists("Actor %s already exists", targetRef.Name).WithCause(err)
		}
		if errors.Is(err, store.ErrFailedPrecondition) {
			return nil, apierror.FailedPrecondition("Atespace %s not found", targetRef.Atespace).WithCause(err)
		}
		return nil, fmt.Errorf("while creating branch actor %s: %w", targetRef, err)
	}
	createdBranch = storedBranch
	logActorStateChanged(leaseCtx, storedBranch, ateattr.OperationFork)

	deleteStrandedBranch := func(branchUID string) {
		closeTargetLease()
		closeSourceLease()
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if _, derr := w.DeleteActor(cleanupCtx, targetRef, store.Precondition{UID: branchUID}); derr != nil {
			slog.WarnContext(cleanupCtx, "Failed to delete stranded forked actor",
				slog.Any("actor", targetRef), slog.String("uid", branchUID), slog.Any("err", derr))
		}
	}

	seededBranch := storedBranch
	if plan.needsSnapshotTransfer {
		seededBranch, err = w.executeForkSnapshot(leaseCtx, sourceRef, sourceActor, actorTemplate, storedBranch, plan)
		if err != nil {
			deleteStrandedBranch(storedBranch.GetMetadata().GetUid())
			return nil, err
		}
		createdBranch = seededBranch
	}

	// Release both leases before resuming the branch so the source actor can
	// continue serving, suspending, or forking immediately.
	closeTargetLease()
	closeSourceLease()

	if suspend {
		return seededBranch, nil
	}

	resumedBranch, _, err := w.ResumeActor(ctx, targetRef, store.Precondition{UID: seededBranch.GetMetadata().GetUid()})
	if err != nil {
		deleteStrandedBranch(seededBranch.GetMetadata().GetUid())
		return nil, err
	}
	createdBranch = resumedBranch
	return resumedBranch, nil
}

func (w *ActorWorkflow) loadSourceActorForFork(
	ctx context.Context,
	sourceRef resources.ActorRef,
	precondition store.Precondition,
	inActor *ateapi.Actor,
) (*ateapi.Actor, *ateapi.ActorTemplate, error) {
	sourceActor, err := w.store.GetActor(ctx, sourceRef)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil, apierror.NotFound("source Actor %s not found", sourceRef).WithCause(err)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("while getting source actor %s: %w", sourceRef, err)
	}
	if err := checkActorPreconditions(sourceRef, precondition, sourceActor); err != nil {
		return nil, nil, err
	}
	if sourceActor.GetMetadata().GetDeleteTime() != nil {
		return nil, nil, apierror.FailedPrecondition("source Actor %s is being deleted", sourceRef)
	}
	state := sourceActor.GetStatus().GetState()
	if state != ateapi.ActorState_ACTOR_STATE_RUNNING && state != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
		return nil, nil, apierror.FailedPrecondition("source Actor %s must be RUNNING or SUSPENDED to be forked (got: %v)", sourceRef, state)
	}

	if !proto.Equal(inActor.GetActorTemplate(), sourceActor.GetActorTemplate()) {
		return nil, nil, apierror.InvalidArgument("actor.actor_template must match source_actor.actor_template %s/%s",
			sourceActor.GetActorTemplate().GetAtespace(), sourceActor.GetActorTemplate().GetName())
	}

	actorTemplate, err := resolveActorTemplate(ctx, w.store, sourceActor)
	if err != nil {
		return nil, nil, err
	}
	if templateHasExternalVolumes(actorTemplate) {
		return nil, nil, apierror.FailedPrecondition("ForkActor does not support ActorTemplates with external volumes")
	}
	fidelity := actorTemplate.GetSnapshotConfig().GetPreferredFidelity()
	if state == ateapi.ActorState_ACTOR_STATE_RUNNING &&
		fidelity != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED &&
		fidelity != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		return nil, nil, apierror.FailedPrecondition("forking a running Actor requires MEMORY snapshot fidelity")
	}
	return sourceActor, actorTemplate, nil
}

type forkSnapshotPlan struct {
	needsSnapshotTransfer bool
	borrowedTagSnapshot   *ateapi.Snapshot

	isRunning           bool
	srcSnap             *ateapi.Snapshot
	sourceNode          string
	sourceWorkerUID     string
	sandboxRuntime      *ateapi.ActorSandboxRuntime
	fidelity            ateapi.SnapshotFidelity
	snapshotTemplateUID string
	caps                *ateapi.SnapshotCapabilities
	useLocalFastPath    bool
	copyDurableDirectly bool
	initialAssignedNode string
}

func (w *ActorWorkflow) planForkSnapshot(
	ctx context.Context,
	sourceRef resources.ActorRef,
	sourceActor *ateapi.Actor,
	actorTemplate *ateapi.ActorTemplate,
	inActor *ateapi.Actor,
	suspend bool,
) (*forkSnapshotPlan, error) {
	isRunning := sourceActor.GetStatus().GetState() == ateapi.ActorState_ACTOR_STATE_RUNNING
	var srcSnap *ateapi.Snapshot
	if !isRunning {
		srcSnap = snapshotToResume(sourceActor.GetStatus())
		if srcSnap == nil {
			return &forkSnapshotPlan{}, nil
		}
		if srcSnap.GetOwner() == ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG {
			borrowed := proto.CloneOf(srcSnap)
			borrowed.Generation = 1
			borrowed.Locality = ""
			return &forkSnapshotPlan{borrowedTagSnapshot: borrowed}, nil
		}
	}

	plan := &forkSnapshotPlan{
		needsSnapshotTransfer: true,
		isRunning:             isRunning,
		srcSnap:               srcSnap,
	}

	var requiredRuntime *ateapi.ActorSandboxRuntime
	if isRunning {
		assign := sourceActor.GetStatus().GetWorkerAssignment()
		plan.sourceNode = assign.GetNodeName()
		plan.sourceWorkerUID = assign.GetWorkerPodUid()
		plan.sandboxRuntime = assign.GetSandboxRuntime()
		plan.fidelity = actorTemplate.GetSnapshotConfig().GetPreferredFidelity()
		plan.snapshotTemplateUID = actorTemplate.GetMetadata().GetUid()
		requiredRuntime = plan.sandboxRuntime
	} else {
		plan.sourceNode = srcSnap.GetLocality()
		plan.sandboxRuntime = srcSnap.GetSandboxRuntime()
		plan.fidelity = srcSnap.GetFidelity()
		plan.caps = srcSnap.GetCapabilities()
		plan.snapshotTemplateUID = srcSnap.GetActorTemplateUid()
		if plan.snapshotTemplateUID == "" {
			plan.snapshotTemplateUID = actorTemplate.GetMetadata().GetUid()
		}
		requiredRuntime = requiredSnapshotRuntime(srcSnap, actorTemplate)
	}
	if plan.fidelity == ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED {
		plan.fidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	}

	if plan.sourceNode != "" {
		if suspend {
			plan.useLocalFastPath = true
		} else {
			probe := scheduling.Constraints{
				SandboxClass:         plan.sandboxRuntime.GetSandboxClass(),
				SnapshotRuntime:      hardware.NewRequirement(requiredRuntime),
				MinFidelity:          ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
				RequiredCapabilities: scheduling.NewCapabilityRequirement(plan.caps.GetRequired()),
				ActorSelector:        labels.SelectorFromSet(labels.Set(inActor.GetWorkerSelector().GetMatchLabels())),
				PreferredNode:        plan.sourceNode,
				Limits:               actorTemplate.GetResources().GetLimits(),
			}
			if requiredRuntime != nil {
				probe.MinFidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
			}
			if sel := actorTemplate.GetWorkerSelector(); sel != nil {
				probe.TemplateSelector = labels.SelectorFromSet(labels.Set(sel.GetMatchLabels()))
			}
			if placement, schedErr := w.scheduler.Schedule(ctx, probe); schedErr == nil &&
				placement.Worker.GetNodeName() == plan.sourceNode &&
				placement.Fidelity >= ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
				plan.useLocalFastPath = true
			}
		}
	}

	if !isRunning && !plan.useLocalFastPath && srcSnap.GetDurableSnapshot().GetState() == ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
		plan.copyDurableDirectly = true
		return plan, nil
	}

	if plan.sourceNode == "" {
		return nil, apierror.FailedPrecondition("source Actor %s has no reachable node or completed durable snapshot to fork from", sourceRef)
	}

	// Set AssignedNode before calling atelet.ForkSnapshot so MintWorkerActorJwt
	// authorizes sourceNode's atelet to upload the branch's snapshot.
	plan.initialAssignedNode = plan.sourceNode
	return plan, nil
}

func (w *ActorWorkflow) executeForkSnapshot(
	ctx context.Context,
	sourceRef resources.ActorRef,
	sourceActor *ateapi.Actor,
	actorTemplate *ateapi.ActorTemplate,
	branchActor *ateapi.Actor,
	plan *forkSnapshotPlan,
) (*ateapi.Actor, error) {
	targetRef := resources.ActorRefFromActor(branchActor)
	snapName := resources.NewSnapshotName()
	dstURI, err := w.newInProgressSnapshotURI(actorTemplate, branchActor, snapName)
	if err != nil {
		return nil, err
	}

	// Record the in-progress snapshot on the branch before transferring bytes so
	// DeleteActor cleans up dstURI if the transfer or final update fails.
	pendingSnap := newDurableSnapshot(
		1,
		ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR,
		plan.fidelity,
		plan.snapshotTemplateUID,
		dstURI.Name(),
		dstURI.String(),
		ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING,
	)
	pendingSnap.SandboxRuntime = proto.CloneOf(plan.sandboxRuntime)
	pendingSnap.Capabilities = proto.CloneOf(plan.caps)
	updated, err := w.store.UpdateActor(ctx, targetRef, store.PreconditionFrom(branchActor), func(toUpdate *ateapi.Actor) error {
		toUpdate.Status.LastAssignedGeneration = 1
		toUpdate.Status.Snapshots = []*ateapi.Snapshot{pendingSnap}
		return nil
	})
	if err != nil {
		return nil, actorWriteError(targetRef, branchActor.GetMetadata().GetUid(), err)
	}
	branchActor = updated

	hasCompletedDurable := !plan.isRunning &&
		plan.srcSnap.GetDurableSnapshot().GetState() == ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	fallbackToDurableCopy := func() (*ateapi.Actor, error) {
		if cerr := w.copyDurableSourceSnapshot(ctx, plan.srcSnap, dstURI); cerr != nil {
			return nil, cerr
		}
		return w.finalizeBranchSnapshot(ctx, branchActor, dstURI, plan, plan.caps, "", true)
	}

	if plan.copyDurableDirectly {
		return fallbackToDurableCopy()
	}

	ateletConn, err := w.dialer.DialForAteletOnNode(plan.sourceNode)
	if err != nil {
		if hasCompletedDurable {
			return fallbackToDurableCopy()
		}
		return nil, apierror.Unavailable("while getting atelet conn for node %q: %w", plan.sourceNode, err)
	}

	uploadMode := ateletpb.UploadMode_UPLOAD_MODE_DEFERRED
	if !plan.useLocalFastPath {
		uploadMode = ateletpb.UploadMode_UPLOAD_MODE_IMMEDIATE
	}

	var workloadSpec *ateletpb.WorkloadSpec
	if plan.isRunning {
		workloadSpec, err = workloadSpecFromActorTemplate(actorTemplate, nil, nil)
		if err != nil {
			return nil, err
		}
	}

	forkReq := &ateletpb.ForkSnapshotRequest{
		Atespace:              sourceRef.Atespace,
		SourceActorName:       sourceRef.Name,
		SourceActorUid:        sourceActor.GetMetadata().GetUid(),
		SourceWorkerPodUid:    plan.sourceWorkerUID,
		SourceSpec:            workloadSpec,
		ActorTemplateAtespace: sourceActor.GetActorTemplate().GetAtespace(),
		ActorTemplateName:     sourceActor.GetActorTemplate().GetName(),
		TargetActorName:       branchActor.GetMetadata().GetName(),
		TargetActorUid:        branchActor.GetMetadata().GetUid(),
		TargetSnapshot: &ateletpb.Snapshot{
			SnapshotUuid: dstURI.Name(),
			Generation:   1,
			Fidelity:     fidelityToAtelet(plan.fidelity),
			Object:       &ateletpb.ObjectStorage{SnapshotUri: dstURI.String()},
		},
		UploadConfig: &ateletpb.UploadConfig{Mode: uploadMode},
	}
	if !plan.isRunning {
		forkReq.SourceSnapshotUuid = plan.srcSnap.GetUuid()
	}

	forkResp, err := ateletpb.NewAteletClient(ateletConn).ForkSnapshot(ctx, forkReq)
	if err != nil {
		if hasCompletedDurable && (status.Code(err) == codes.NotFound || status.Code(err) == codes.Unavailable) {
			return fallbackToDurableCopy()
		}
		return nil, mapForkAteletError(ctx, err)
	}

	caps := plan.caps
	var rawRepCaps *ateletpb.SnapshotCapabilities
	if rep := forkResp.GetState().GetLatestLocal(); rep != nil && rep.GetCapabilities() != nil {
		rawRepCaps = rep.GetCapabilities()
	} else if rep := forkResp.GetState().GetLatestDurable(); rep != nil && rep.GetCapabilities() != nil {
		rawRepCaps = rep.GetCapabilities()
	}
	if rawRepCaps != nil {
		normCaps, cerr := normalizeAndValidateSnapshotCapabilities(ctx, w.gates, targetRef, rawRepCaps)
		if cerr != nil {
			return nil, apierror.Internal("invalid snapshot capabilities reported by atelet: %v", cerr)
		}
		caps = normCaps
	}

	durableDone := uploadMode == ateletpb.UploadMode_UPLOAD_MODE_IMMEDIATE ||
		forkResp.GetState().GetLatestDurable() != nil
	pinnedNode := ""
	if plan.useLocalFastPath && forkResp.GetState().GetLatestLocal() != nil {
		pinnedNode = plan.sourceNode
	}

	return w.finalizeBranchSnapshot(ctx, branchActor, dstURI, plan, caps, pinnedNode, durableDone)
}

func (w *ActorWorkflow) copyDurableSourceSnapshot(ctx context.Context, srcSnap *ateapi.Snapshot, dstURI resources.SnapshotURI) error {
	if w.objectStorePlugin == nil {
		return nil
	}
	srcURI, err := resources.ParseSnapshotURI(srcSnap.GetDurableSnapshot().GetObject().GetSnapshotUri())
	if err != nil {
		return fmt.Errorf("while parsing source snapshot URI: %w", err)
	}
	if err := w.copySnapshot(ctx, srcURI.Prefix(), dstURI.Prefix()); err != nil {
		return fmt.Errorf("while copying durable snapshot for fork: %w", err)
	}
	return nil
}

func (w *ActorWorkflow) finalizeBranchSnapshot(
	ctx context.Context,
	branchActor *ateapi.Actor,
	dstURI resources.SnapshotURI,
	plan *forkSnapshotPlan,
	caps *ateapi.SnapshotCapabilities,
	pinnedNode string,
	durableCompleted bool,
) (*ateapi.Actor, error) {
	storageState := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
	if durableCompleted {
		storageState = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	}
	snap := newDurableSnapshot(
		1,
		ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR,
		plan.fidelity,
		plan.snapshotTemplateUID,
		dstURI.Name(),
		dstURI.String(),
		storageState,
	)
	snap.SandboxRuntime = proto.CloneOf(plan.sandboxRuntime)
	snap.Capabilities = proto.CloneOf(caps)
	if pinnedNode != "" {
		snap.Locality = pinnedNode
	}

	targetRef := resources.ActorRefFromActor(branchActor)
	updated, err := w.store.UpdateActor(ctx, targetRef, store.PreconditionFrom(branchActor), func(toUpdate *ateapi.Actor) error {
		toUpdate.Status.LastAssignedGeneration = 1
		toUpdate.Status.Snapshots = []*ateapi.Snapshot{snap}
		toUpdate.Status.AssignedNode = pinnedNode
		return nil
	})
	if err != nil {
		return nil, actorWriteError(targetRef, branchActor.GetMetadata().GetUid(), err)
	}
	return updated, nil
}

func mapForkAteletError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("while calling atelet ForkSnapshot: %w: %w", err, ctx.Err())
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.Canceled, codes.DeadlineExceeded:
		return apierror.Unavailable("while calling atelet ForkSnapshot: %w", err)
	case codes.FailedPrecondition, codes.NotFound:
		return apierror.FailedPrecondition("while calling atelet ForkSnapshot: %w", err)
	case codes.InvalidArgument:
		return apierror.InvalidArgument("while calling atelet ForkSnapshot: %w", err)
	default:
		return apierror.Internal("while calling atelet ForkSnapshot: %w", err)
	}
}
