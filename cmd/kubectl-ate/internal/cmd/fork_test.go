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

package cmd

import (
	"bytes"
	"context"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/testing/protocmp"
)

type fakeForkActorClient struct {
	source  *ateapi.Actor
	gotGet  *ateapi.GetActorRequest
	gotFork *ateapi.ForkActorRequest
	forked  *ateapi.Actor
}

func (f *fakeForkActorClient) GetActor(_ context.Context, in *ateapi.GetActorRequest, _ ...grpc.CallOption) (*ateapi.Actor, error) {
	f.gotGet = in
	return f.source, nil
}

func (f *fakeForkActorClient) ForkActor(_ context.Context, in *ateapi.ForkActorRequest, _ ...grpc.CallOption) (*ateapi.ForkActorResponse, error) {
	f.gotFork = in
	return &ateapi.ForkActorResponse{Actor: f.forked}, nil
}

func TestForkActorRunner_InheritsTemplateAndOverridesSelector(t *testing.T) {
	client := &fakeForkActorClient{
		source: &ateapi.Actor{
			Metadata:       &ateapi.ResourceMetadata{Atespace: "team-rl", Name: "parent-1"},
			ActorTemplate:  &ateapi.ObjectRef{Atespace: "shared", Name: "rl-env"},
			WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"old": "label"}},
		},
		forked: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: "team-rl", Name: "branch-1"},
			ActorTemplate: &ateapi.ObjectRef{Atespace: "shared", Name: "rl-env"},
			Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		},
	}

	var stdout bytes.Buffer
	runner := &forkActorRunner{
		client:            client,
		atespace:          "team-rl",
		newName:           "branch-1",
		fromName:          "parent-1",
		workerSelectorRaw: "pool=gpu,tier=fast",
		workerSelectorSet: true,
		suspend:           true,
		outputFmt:         "table",
		stdout:            &stdout,
	}
	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("runner.Run: %v", err)
	}

	wantFork := &ateapi.ForkActorRequest{
		SourceActor: &ateapi.ObjectRef{Atespace: "team-rl", Name: "parent-1"},
		Actor: &ateapi.Actor{
			Metadata:       &ateapi.ResourceMetadata{Atespace: "team-rl", Name: "branch-1"},
			ActorTemplate:  &ateapi.ObjectRef{Atespace: "shared", Name: "rl-env"},
			WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"pool": "gpu", "tier": "fast"}},
		},
		Suspend: true,
	}
	if diff := cmp.Diff(wantFork, client.gotFork, protocmp.Transform()); diff != "" {
		t.Errorf("ForkActorRequest mismatch (-want +got):\n%s", diff)
	}
}

func TestForkActorArgsValidation(t *testing.T) {
	t.Cleanup(func() {
		forkActorAtespaceFlag = ""
		forkActorFromFlag = ""
		for _, name := range []string{"atespace", "from"} {
			if f := forkActorCmd.Flags().Lookup(name); f != nil {
				f.Changed = false
			}
		}
	})

	forkActorAtespaceFlag = "team-rl"
	forkActorFromFlag = "parent-1"
	_ = forkActorCmd.Flags().Set("atespace", "team-rl")
	_ = forkActorCmd.Flags().Set("from", "parent-1")

	runCommandArgsTests(t, []commandArgsTest{
		{name: "valid single branch name", command: forkActorCmd, args: []string{"branch-1"}, wantErr: false},
		{name: "missing branch name", command: forkActorCmd, args: nil, wantErr: true},
		{name: "extra positional arg", command: forkActorCmd, args: []string{"b1", "b2"}, wantErr: true},
	})
}
