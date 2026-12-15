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

package functionaltest

import (
	"slices"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
	"go.ate.dev/substrate/internal/preview"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newForkHarness(t *testing.T) *harness.Harness {
	return harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateActorFork))
}

func forkBranchActorSpec(atespace, name string, tmpl *ateapi.ActorTemplate) *ateapi.Actor {
	return &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
		ActorTemplate: &ateapi.ObjectRef{Atespace: tmpl.GetMetadata().GetAtespace(), Name: tmpl.GetMetadata().GetName()},
	}
}

func TestForkActor_RequiresPreviewOptIn(t *testing.T) {
	t.Parallel()
	t.Run("server gate disabled", func(t *testing.T) {
		t.Parallel()
		h := harness.New(t, harness.WithPreviewClient())
		as := h.CreateAtespace("team-fork-gate-off")
		pool := h.CreateWorkerPool("pool1", nil)
		h.AddWorker(pool, h.Node("a"))
		tmpl := h.NewTemplate(as, pool)
		parent := h.RunningActor(as, tmpl)

		_, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
			SourceActor: harness.ActorRef(parent),
			Actor:       forkBranchActorSpec(as, "branch", tmpl),
		})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("ForkActor with server gate off = %v, want FailedPrecondition", err)
		}
	})

	t.Run("client preview header missing", func(t *testing.T) {
		t.Parallel()
		h := newForkHarness(t)
		as := h.CreateAtespace("team-fork-preview")
		pool := h.CreateWorkerPool("pool1", nil)
		h.AddWorker(pool, h.Node("a"))
		tmpl := h.NewTemplate(as, pool)
		parent := h.RunningActor(as, tmpl)

		_, err := h.ControlWithoutPreview().ForkActor(t.Context(), &ateapi.ForkActorRequest{
			SourceActor: harness.ActorRef(parent),
			Actor:       forkBranchActorSpec(as, "branch", tmpl),
		})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("ForkActor without preview header = %v, want FailedPrecondition", err)
		}
	})
}

func TestForkActor_LiveRunningSameNodeZeroObjectStore(t *testing.T) {
	t.Parallel()
	h := newForkHarness(t)
	as := h.CreateAtespace("team-fork")
	pool := h.CreateWorkerPool("pool1", nil)
	nodeA := h.Node("a")
	h.AddWorker(pool, nodeA)
	h.AddWorker(pool, nodeA)

	tmpl := h.NewTemplate(as, pool)
	parent := h.RunningActor(as, tmpl)

	objectsBefore := slices.Clone(h.ObjectStore.Objects())

	forkResp, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, "branch-same-node", tmpl),
	})
	if err != nil {
		t.Fatalf("ForkActor: %v", err)
	}
	branch := forkResp.GetActor()
	if got := branch.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Fatalf("branch state = %v, want RUNNING", got)
	}
	if got := branch.GetStatus().GetWorkerAssignment().GetNodeName(); got != nodeA.Name {
		t.Fatalf("branch node = %q, want same-node %q", got, nodeA.Name)
	}

	if got := h.ObjectStore.Objects(); !slices.Equal(got, objectsBefore) {
		t.Fatalf("same-node ForkActor wrote unexpected objects: before=%v after=%v", objectsBefore, got)
	}

	refreshedParent := h.GetActor(harness.ActorRef(parent))
	if got := refreshedParent.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Fatalf("parent state after live fork = %v, want RUNNING", got)
	}
	if len(nodeA.Atelet.Sandboxes()) != 2 {
		t.Fatalf("node-a running sandboxes = %d, want 2 (parent + branch)", len(nodeA.Atelet.Sandboxes()))
	}
}

func TestForkActor_LiveRunningOverflowsAndAuthorizesSnapshotJWT(t *testing.T) {
	t.Parallel()
	h := newForkHarness(t)
	as := h.CreateAtespace("team-overflow")
	pool := h.CreateWorkerPool("pool1", nil)
	nodeA := h.Node("a")
	nodeB := h.Node("b")

	// Node A fits 2 actors (parent + 1 local branch); Node B fits 2 overflow branches.
	h.AddWorker(pool, nodeA)
	h.AddWorker(pool, nodeA)
	h.AddWorker(pool, nodeB)
	h.AddWorker(pool, nodeB)

	tmpl := h.NewTemplate(as, pool)
	parent := h.RunningActor(as, tmpl)
	if parent.GetStatus().GetWorkerAssignment().GetNodeName() == nodeB.Name {
		nodeA, nodeB = nodeB, nodeA
	}
	objectsBefore := slices.Clone(h.ObjectStore.Objects())

	// Branch 1 takes the same-node fast path with zero object-store writes.
	resp1, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, "branch-1", tmpl),
	})
	if err != nil {
		t.Fatalf("ForkActor(branch-1): %v", err)
	}
	if got := resp1.GetActor().GetStatus().GetWorkerAssignment().GetNodeName(); got != nodeA.Name {
		t.Fatalf("branch-1 node = %q, want %q", got, nodeA.Name)
	}
	if !slices.Equal(h.ObjectStore.Objects(), objectsBefore) {
		t.Fatalf("same-node branch-1 wrote to object store")
	}

	// Branch 2 overflows off full nodeA via UPLOAD_MODE_IMMEDIATE: verify nodeA's
	// atelet can mint the worker-for-actor JWT during ForkSnapshot, and once
	// branch-2 runs on nodeB, only nodeB is authorized for it.
	gate := nodeA.Atelet.On(harness.AteletForkSnapshot).Block()
	forkCh := make(chan *ateapi.ForkActorResponse, 1)
	errCh := make(chan error, 1)
	go func() {
		r, ferr := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
			SourceActor: harness.ActorRef(parent),
			Actor:       forkBranchActorSpec(as, "branch-2", tmpl),
		})
		forkCh <- r
		errCh <- ferr
	}()
	gate.Wait(t)

	inFlightBranch := h.GetActor(&ateapi.ObjectRef{Atespace: as, Name: "branch-2"})
	_, jwtErr := nodeA.WorkerService().MintWorkerActorJwt(t.Context(), &ateapi.MintWorkerActorJwtRequest{
		Actor:     &ateapi.ObjectRef{Atespace: as, Name: "branch-2"},
		ActorUid:  inFlightBranch.GetMetadata().GetUid(),
		Audiences: []string{"snapshot-plugin"},
	})
	gate.Release()
	if jwtErr != nil {
		t.Fatalf("MintWorkerActorJwt from source node during overflow ForkSnapshot failed: %v", jwtErr)
	}

	if ferr := <-errCh; ferr != nil {
		t.Fatalf("ForkActor(branch-2): %v", ferr)
	}
	resp2 := <-forkCh
	if got := resp2.GetActor().GetStatus().GetWorkerAssignment().GetNodeName(); got != nodeB.Name {
		t.Fatalf("branch-2 node = %q, want overflow %q", got, nodeB.Name)
	}

	// After overflow onto nodeB, nodeA can no longer mint credentials for branch-2.
	if _, err := nodeA.WorkerService().MintWorkerActorJwt(t.Context(), &ateapi.MintWorkerActorJwtRequest{
		Actor:     &ateapi.ObjectRef{Atespace: as, Name: "branch-2"},
		ActorUid:  resp2.GetActor().GetMetadata().GetUid(),
		Audiences: []string{"snapshot-plugin"},
	}); status.Code(err) != codes.NotFound {
		t.Errorf("MintWorkerActorJwt from source node after overflow = %v, want NotFound", err)
	}
	if _, err := nodeB.WorkerService().MintWorkerActorJwt(t.Context(), &ateapi.MintWorkerActorJwtRequest{
		Actor:     &ateapi.ObjectRef{Atespace: as, Name: "branch-2"},
		ActorUid:  resp2.GetActor().GetMetadata().GetUid(),
		Audiences: []string{"snapshot-plugin"},
	}); err != nil {
		t.Errorf("MintWorkerActorJwt from overflow target node failed: %v", err)
	}
}

func TestForkActor_FromSuspendedAndPreconditions(t *testing.T) {
	t.Parallel()
	h := newForkHarness(t)
	as := h.CreateAtespace("team-susp")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	tmpl := h.NewTemplate(as, pool)
	parent := h.SuspendedActor(as, tmpl)

	// Mismatched version guard fails with Aborted and creates no branch.
	_, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, "dormant-branch", tmpl),
		Options:     &ateapi.ForkActorRequest_Options{Version: parent.GetMetadata().GetVersion() + 99},
		Suspend:     true,
	})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("ForkActor with stale version = %v, want Aborted", err)
	}

	forkResp, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, "dormant-branch", tmpl),
		Options: &ateapi.ForkActorRequest_Options{
			Version: parent.GetMetadata().GetVersion(),
			Uid:     parent.GetMetadata().GetUid(),
		},
		Suspend: true,
	})
	if err != nil {
		t.Fatalf("ForkActor(suspend=true): %v", err)
	}
	if got := forkResp.GetActor().GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("branch state = %v, want SUSPENDED", got)
	}

	resumed, err := h.ResumeActorWithRetries(t.Context(), &ateapi.ResumeActorRequest{
		Actor: harness.ActorRef(forkResp.GetActor()),
	})
	if err != nil {
		t.Fatalf("ResumeActor(dormant-branch): %v", err)
	}
	if got := resumed.GetActor().GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Fatalf("resumed branch state = %v, want RUNNING", got)
	}
}

func TestForkActor_SuspendedFallsBackToDurableCopyWhenSourceNodeUnavailable(t *testing.T) {
	t.Parallel()
	h := newForkHarness(t)
	as := h.CreateAtespace("team-susp-fallback")
	pool := h.CreateWorkerPool("pool1", nil)
	nodeA := h.Node("a")
	h.AddWorker(pool, nodeA)
	tmpl := h.NewTemplate(as, pool)
	parent := h.SuspendedActor(as, tmpl)

	// Simulate nodeA's atelet going unavailable while parent holds a COMPLETED durable snapshot.
	nodeA.Atelet.On(harness.AteletForkSnapshot).FailNext(harness.ErrUnavailable)
	forkResp, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, "durable-fallback-branch", tmpl),
		Suspend:     true,
	})
	if err != nil {
		t.Fatalf("ForkActor(suspended durable fallback): %v", err)
	}
	if got := forkResp.GetActor().GetStatus().GetAssignedNode(); got != "" {
		t.Errorf("branch AssignedNode after durable fallback = %q, want empty", got)
	}
}

func TestForkActor_ClearsWorkerSelectorWhenOmittedInRequest(t *testing.T) {
	t.Parallel()
	h := newForkHarness(t)
	as := h.CreateAtespace("team-clear-sel")
	pool := h.CreateWorkerPool("pool1", map[string]string{"tier": "fast"})
	h.AddWorker(pool, h.Node("a"))
	tmpl := h.NewTemplate(as, pool)
	parent := h.NewActor(as, tmpl, func(a *ateapi.Actor) {
		a.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "fast"}}
	})

	forkResp, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, "cleared-selector-branch", tmpl),
		Suspend:     true,
	})
	if err != nil {
		t.Fatalf("ForkActor: %v", err)
	}
	if got := forkResp.GetActor().GetWorkerSelector(); got != nil {
		t.Errorf("branch WorkerSelector = %v, want nil when omitted in request", got)
	}
}

func TestForkActor_PreservesBuildTemplateUIDAfterRepoint(t *testing.T) {
	t.Parallel()
	h := newForkHarness(t)
	as := h.CreateAtespace("team-repoint")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	tmplV1 := h.NewTemplate(as, pool)
	tmplV2 := h.NewTemplate(as, pool)

	parent := h.SuspendedActor(as, tmplV1)
	repointed := protoCloneActor(parent)
	repointed.ActorTemplate = &ateapi.ObjectRef{Atespace: as, Name: tmplV2.GetMetadata().GetName()}
	parent, err := h.Control.UpdateActor(t.Context(), &ateapi.UpdateActorRequest{Actor: repointed})
	if err != nil {
		t.Fatalf("UpdateActor(repoint): %v", err)
	}

	forkResp, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, "branch-repointed", tmplV2),
		Suspend:     true,
	})
	if err != nil {
		t.Fatalf("ForkActor(repointed): %v", err)
	}
	snaps := forkResp.GetActor().GetStatus().GetSnapshots()
	if len(snaps) != 1 || snaps[0].GetActorTemplateUid() != tmplV1.GetMetadata().GetUid() {
		t.Fatalf("branch snapshot ActorTemplateUid = %q, want original build template %q",
			snaps[0].GetActorTemplateUid(), tmplV1.GetMetadata().GetUid())
	}
}

func TestForkActor_FailureCleansUpBranchForRetry(t *testing.T) {
	t.Parallel()
	h := newForkHarness(t)
	as := h.CreateAtespace("team-retry")
	pool := h.CreateWorkerPool("pool1", nil)
	node := h.Node("a")
	h.AddWorker(pool, node)
	h.AddWorker(pool, node)
	tmpl := h.NewTemplate(as, pool)
	parent := h.RunningActor(as, tmpl)

	node.Atelet.On(harness.AteletForkSnapshot).FailNext(harness.ErrUnavailable)
	if _, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, "retry-branch", tmpl),
	}); status.Code(err) != codes.Unavailable {
		t.Fatalf("first ForkActor = %v, want Unavailable", err)
	}
	if _, err := h.Control.GetActor(t.Context(), &ateapi.GetActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: as, Name: "retry-branch"},
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("stranded branch after failed ForkActor = %v, want NotFound", err)
	}

	retryResp, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, "retry-branch", tmpl),
	})
	if err != nil {
		t.Fatalf("retried ForkActor = %v, want success", err)
	}
	if got := retryResp.GetActor().GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_RUNNING {
		t.Fatalf("retried branch state = %v, want RUNNING", got)
	}
}

func TestForkActor_BlocksResumeUntilSnapshotRecorded(t *testing.T) {
	t.Parallel()
	h := newForkHarness(t)
	as := h.CreateAtespace("fork-lease")
	pool := h.CreateWorkerPool("pool", nil)
	node := h.Node("a")
	h.AddWorker(pool, node)
	h.AddWorker(pool, node)
	tmpl := h.NewTemplate(as, pool)
	parent := h.RunningActor(as, tmpl)
	gate := node.Atelet.On(harness.AteletForkSnapshot).Block()
	forked := make(chan error, 1)
	go func() {
		_, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
			SourceActor: harness.ActorRef(parent),
			Actor:       forkBranchActorSpec(as, "branch", tmpl),
		})
		forked <- err
	}()
	gate.Wait(t)
	_, resumeErr := h.Control.ResumeActor(t.Context(), &ateapi.ResumeActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: as, Name: "branch"},
	})
	gate.Release()
	forkErr := <-forked
	if status.Code(resumeErr) != codes.Aborted {
		t.Errorf("ResumeActor during fork = %v, want Aborted", resumeErr)
	}
	if forkErr != nil {
		t.Errorf("ForkActor = %v, want success", forkErr)
	}
}

func TestForkActor_RejectsLiveLowerFidelity(t *testing.T) {
	t.Parallel()
	h := newForkHarness(t)
	as := h.CreateAtespace("fork-fidelity")
	pool := h.CreateWorkerPool("pool", nil)
	node := h.Node("a")
	h.AddWorker(pool, node)
	tmpl := h.NewTemplate(as, pool, func(tmpl *ateapi.ActorTemplate) {
		tmpl.SnapshotConfig = &ateapi.SnapshotConfig{PreferredFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS}
	})
	parent := h.RunningActor(as, tmpl)
	branch := &ateapi.ObjectRef{Atespace: as, Name: "branch"}
	_, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, branch.Name, tmpl),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("ForkActor = %v, want FailedPrecondition", err)
	}
	if _, err := h.Control.GetActor(t.Context(), &ateapi.GetActorRequest{Actor: branch}); status.Code(err) != codes.NotFound {
		t.Errorf("GetActor(branch) = %v, want NotFound", err)
	}
}

func TestForkActor_ValidationAndConflicts(t *testing.T) {
	t.Parallel()
	h := newForkHarness(t)
	as := h.CreateAtespace("team-val")
	otherAs := h.CreateAtespace("team-other")
	pool := h.CreateWorkerPool("pool1", nil)
	h.AddWorker(pool, h.Node("a"))
	tmpl := h.NewTemplate(as, pool)
	otherTmpl := h.NewTemplate(as, pool)
	parent := h.RunningActor(as, tmpl)

	for _, tc := range []struct {
		name string
		req  *ateapi.ForkActorRequest
		want codes.Code
	}{
		{
			name: "self-fork",
			req: &ateapi.ForkActorRequest{
				SourceActor: harness.ActorRef(parent),
				Actor:       forkBranchActorSpec(as, parent.GetMetadata().GetName(), tmpl),
			},
			want: codes.InvalidArgument,
		},
		{
			name: "cross-atespace",
			req: &ateapi.ForkActorRequest{
				SourceActor: harness.ActorRef(parent),
				Actor:       forkBranchActorSpec(otherAs, "branch-x", tmpl),
			},
			want: codes.InvalidArgument,
		},
		{
			name: "mismatched template",
			req: &ateapi.ForkActorRequest{
				SourceActor: harness.ActorRef(parent),
				Actor:       forkBranchActorSpec(as, "branch-y", otherTmpl),
			},
			want: codes.InvalidArgument,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := h.Control.ForkActor(t.Context(), tc.req); status.Code(err) != tc.want {
				t.Fatalf("ForkActor(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}

	existing := h.NewActor(as, tmpl)
	_, err := h.Control.ForkActor(t.Context(), &ateapi.ForkActorRequest{
		SourceActor: harness.ActorRef(parent),
		Actor:       forkBranchActorSpec(as, existing.GetMetadata().GetName(), tmpl),
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate target err = %v, want AlreadyExists", err)
	}
}

func protoCloneActor(a *ateapi.Actor) *ateapi.Actor {
	return mutated(a, func(*ateapi.Actor) {})
}
