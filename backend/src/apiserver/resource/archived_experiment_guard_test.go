// Copyright 2026 The Kubeflow Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package resource

// ArchiveExperiment archives the experiment's runs and disables its recurring
// runs, and UnarchiveRun refuses to restore a run while its experiment is
// archived. These tests check that new work cannot be started in an archived
// experiment either, so no active run ends up under an archived experiment.

import (
	"context"
	"testing"

	"github.com/kubeflow/pipelines/backend/src/apiserver/list"
	"github.com/kubeflow/pipelines/backend/src/apiserver/model"
	"github.com/kubeflow/pipelines/backend/src/common/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

func requireFailedPreconditionArchivedExperiment(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	userErr, ok := err.(*util.UserError)
	require.True(t, ok, "expected *util.UserError, got %T: %v", err, err)
	require.Equal(t, codes.FailedPrecondition, userErr.ExternalStatusCode())
	require.Contains(t, err.Error(), "Unarchive the experiment first")
}

func TestCreateRun_RejectsArchivedExperiment(t *testing.T) {
	store, manager, experiment := initWithExperiment(t)
	defer store.Close()
	require.NoError(t, manager.ArchiveExperiment(context.Background(), experiment.UUID))

	_, err := manager.CreateRun(context.Background(), &model.Run{
		DisplayName:  "run-in-archived-experiment",
		ExperimentId: experiment.UUID,
		PipelineSpec: model.PipelineSpec{
			PipelineSpecManifest: model.LargeText(v2SpecHelloWorld),
			RuntimeConfig:        model.RuntimeConfig{Parameters: `{"text":"world"}`},
		},
	})

	requireFailedPreconditionArchivedExperiment(t, err)
	require.Zero(t, store.ExecClientFake.GetWorkflowCount(), "no workflow may be submitted for an archived experiment")
}

func TestCreateJob_RejectsArchivedExperiment(t *testing.T) {
	store, manager, experiment := initWithExperiment(t)
	defer store.Close()
	require.NoError(t, manager.ArchiveExperiment(context.Background(), experiment.UUID))

	_, err := manager.CreateJob(context.Background(), &model.Job{
		DisplayName:  "job-in-archived-experiment",
		Enabled:      true,
		ExperimentId: experiment.UUID,
		PipelineSpec: model.PipelineSpec{
			PipelineSpecManifest: model.LargeText(v2SpecHelloWorld),
		},
	})

	requireFailedPreconditionArchivedExperiment(t, err)
	opts, err := list.NewOptions(&model.Job{}, 10, "", nil)
	require.NoError(t, err)
	jobs, _, _, listErr := manager.ListJobs(&model.FilterContext{}, opts)
	require.NoError(t, listErr)
	require.Empty(t, jobs, "no recurring run may be stored for an archived experiment")
}

func TestEnableJob_RejectsArchivedExperiment(t *testing.T) {
	store, manager, job := initWithJob(t)
	defer store.Close()
	// Archiving the experiment disables its recurring runs.
	require.NoError(t, manager.ArchiveExperiment(context.Background(), job.ExperimentId))

	err := manager.ChangeJobMode(context.Background(), job.UUID, true)

	requireFailedPreconditionArchivedExperiment(t, err)
	stored, getErr := manager.GetJob(job.UUID)
	require.NoError(t, getErr)
	require.False(t, stored.Enabled, "the recurring run must stay disabled")
}

func TestDisableJob_AllowedInArchivedExperiment(t *testing.T) {
	store, manager, job := initWithJob(t)
	defer store.Close()
	require.NoError(t, manager.ArchiveExperiment(context.Background(), job.ExperimentId))

	require.NoError(t, manager.ChangeJobMode(context.Background(), job.UUID, false))
}

func TestCreateRun_AllowedAfterExperimentUnarchived(t *testing.T) {
	store, manager, experiment := initWithExperiment(t)
	defer store.Close()
	require.NoError(t, manager.ArchiveExperiment(context.Background(), experiment.UUID))
	require.NoError(t, manager.UnarchiveExperiment(experiment.UUID))

	_, err := manager.CreateRun(context.Background(), &model.Run{
		DisplayName:  "run-after-unarchive",
		ExperimentId: experiment.UUID,
		PipelineSpec: model.PipelineSpec{
			PipelineSpecManifest: model.LargeText(v2SpecHelloWorld),
			RuntimeConfig:        model.RuntimeConfig{Parameters: `{"text":"world"}`},
		},
	})
	require.NoError(t, err)
}
