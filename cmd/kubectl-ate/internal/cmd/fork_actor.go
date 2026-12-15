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
	"context"
	"fmt"
	"io"

	"github.com/spf13/cobra"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/kubectl-ate/internal/printer"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

var (
	forkActorAtespaceFlag       string
	forkActorFromFlag           string
	forkActorTemplateFlag       string
	forkActorSuspendFlag        bool
	forkActorWorkerSelectorFlag string
)

type forkActorClient interface {
	GetActor(ctx context.Context, in *ateapi.GetActorRequest, opts ...grpc.CallOption) (*ateapi.Actor, error)
	ForkActor(ctx context.Context, in *ateapi.ForkActorRequest, opts ...grpc.CallOption) (*ateapi.ForkActorResponse, error)
}

type forkActorRunner struct {
	client            forkActorClient
	atespace          string
	newName           string
	fromName          string
	templateFlag      string
	templateSet       bool
	workerSelectorRaw string
	workerSelectorSet bool
	suspend           bool
	outputFmt         string
	stdout            io.Writer
}

func (r *forkActorRunner) Run(ctx context.Context) error {
	var templateRef *ateapi.ObjectRef
	if r.templateSet {
		ref, err := parseAtespacedName(r.templateFlag, r.atespace)
		if err != nil {
			return wrapUsageError(err)
		}
		templateRef = ref
	}

	var selector *ateapi.Selector
	if r.workerSelectorSet {
		sel, err := parseWorkerSelector(r.workerSelectorRaw)
		if err != nil {
			return wrapUsageError(err)
		}
		selector = sel
	}

	sourceRef := &ateapi.ObjectRef{Atespace: r.atespace, Name: r.fromName}
	if !r.templateSet || !r.workerSelectorSet {
		source, err := r.client.GetActor(ctx, &ateapi.GetActorRequest{Actor: sourceRef})
		if err != nil {
			return fmt.Errorf("failed to get source actor %q: %w", r.fromName, err)
		}
		if !r.templateSet {
			templateRef = proto.CloneOf(source.GetActorTemplate())
		}
		if !r.workerSelectorSet {
			selector = proto.CloneOf(source.GetWorkerSelector())
		}
	}

	resp, err := r.client.ForkActor(ctx, &ateapi.ForkActorRequest{
		SourceActor: sourceRef,
		Actor: &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{
				Atespace: r.atespace,
				Name:     r.newName,
			},
			ActorTemplate:  templateRef,
			WorkerSelector: selector,
		},
		Suspend: r.suspend,
	})
	if err != nil {
		return fmt.Errorf("failed to fork actor: %w", err)
	}
	return printer.PrintActorTo(r.stdout, resp.GetActor(), r.outputFmt)
}

var forkActorCmd = &cobra.Command{
	Use:   "actor <new-actor-name>",
	Short: "Fork a running or suspended actor into a new branch actor",
	Long: `Fork an existing RUNNING or SUSPENDED actor into a new independent actor.

A RUNNING source actor stays running without interruption. When worker capacity
exists on the source actor's node, the branch is cloned from a node-local
copy-on-write snapshot without an object-storage round-trip; when that node is
full, the snapshot is uploaded to object storage and the branch schedules onto
another eligible node.`,
	Args: exactlyOneArg("<new-actor-name>", "atespace", "from"),
	RunE: func(cmd *cobra.Command, args []string) error {
		apiClient, err := newAPIClient(cmd)
		if err != nil {
			return fmt.Errorf("failed to connect to ate-api-server: %w", err)
		}
		defer apiClient.Close()

		runner := &forkActorRunner{
			client:            apiClient,
			atespace:          forkActorAtespaceFlag,
			newName:           args[0],
			fromName:          forkActorFromFlag,
			templateFlag:      forkActorTemplateFlag,
			templateSet:       cmd.Flags().Changed("template"),
			workerSelectorRaw: forkActorWorkerSelectorFlag,
			workerSelectorSet: cmd.Flags().Changed("worker-selector"),
			suspend:           forkActorSuspendFlag,
			outputFmt:         outputFmt,
			stdout:            cmd.OutOrStdout(),
		}
		return runner.Run(cmd.Context())
	},
}

func init() {
	forkActorCmd.Flags().StringVarP(&forkActorAtespaceFlag, "atespace", "a", "", "the actor's atespace")
	forkActorCmd.Flags().StringVar(&forkActorFromFlag, "from", "", "name of the source actor to fork from")
	forkActorCmd.Flags().StringVar(&forkActorTemplateFlag, "template", "", "actor template (defaults to the source actor's template)")
	forkActorCmd.Flags().BoolVar(&forkActorSuspendFlag, "suspend", false, "leave the forked actor SUSPENDED instead of resuming it")
	forkActorCmd.Flags().StringVar(&forkActorWorkerSelectorFlag, "worker-selector", "", "comma-separated key=value label selector for worker placement")
	forkCmd.AddCommand(forkActorCmd)
}
