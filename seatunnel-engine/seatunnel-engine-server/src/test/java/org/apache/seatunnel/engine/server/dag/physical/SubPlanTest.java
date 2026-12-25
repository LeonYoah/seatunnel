/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineExecutionState;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.map.IMap;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Covers checkpoint coordinator restore decisions for running pipelines with an intentionally
 * closed idle source reader.
 */
class SubPlanTest extends AbstractSeaTunnelServerTest<SubPlanTest> {

    @Test
    void shouldKeepCheckpointCoordinatorStartedWithFinishedIdlePhysicalTask() {
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);

        PhysicalVertex coordinator = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex incrementalReader = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex idleReader = mockPhysicalVertex(ExecutionState.FINISHED);
        when(idleReader.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED))
                .thenReturn(true);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Arrays.asList(incrementalReader, idleReader),
                            Collections.singletonList(coordinator));

            subPlan.setJobMaster(jobMaster);
            subPlan.setCurrPipelineStatus(PipelineStatus.RUNNING);
            subPlan.restorePipelineState();

            verify(checkpointManager).reportedPipelineRunning(1, true);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldResetCheckpointCoordinatorWithFinishedNonIdlePhysicalTask() {
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);

        PhysicalVertex coordinator = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex incrementalReader = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex finishedTransform = mockPhysicalVertex(ExecutionState.FINISHED);
        when(finishedTransform.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED))
                .thenReturn(false);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Arrays.asList(incrementalReader, finishedTransform),
                            Collections.singletonList(coordinator));

            subPlan.setJobMaster(jobMaster);
            subPlan.setCurrPipelineStatus(PipelineStatus.RUNNING);
            subPlan.restorePipelineState();

            verify(checkpointManager).reportedPipelineRunning(1, false);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldRejectFailedPhysicalTaskDuringRunningRestore() {
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);

        PhysicalVertex coordinator = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex incrementalReader = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex failedReader = mockPhysicalVertex(ExecutionState.FAILED);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Arrays.asList(incrementalReader, failedReader),
                            Collections.singletonList(coordinator));

            subPlan.setJobMaster(jobMaster);
            subPlan.setCurrPipelineStatus(PipelineStatus.RUNNING);
            subPlan.restorePipelineState();

            verify(checkpointManager).reportedPipelineRunning(1, false);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldTreatUnknownCoordinatorStateAsNotStarted() {
        PhysicalVertex coordinator = mockPhysicalVertex(null);
        PhysicalVertex runningReader = mockPhysicalVertex(ExecutionState.RUNNING);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Collections.singletonList(runningReader),
                            Collections.singletonList(coordinator));

            Assertions.assertFalse(subPlan.isCheckpointCoordinatorAlreadyStarted());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldOnlyTreatRunningOrRecoverableFinishedPhysicalVertexAsReady() {
        PhysicalVertex runningReader = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex idleReader = mockPhysicalVertex(ExecutionState.FINISHED);
        when(idleReader.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED))
                .thenReturn(true);
        PhysicalVertex finishedTransform = mockPhysicalVertex(ExecutionState.FINISHED);
        when(finishedTransform.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED))
                .thenReturn(false);
        PhysicalVertex failedReader = mockPhysicalVertex(ExecutionState.FAILED);

        Assertions.assertTrue(SubPlan.isRecoverableRunningState(runningReader));
        Assertions.assertTrue(SubPlan.isRecoverableRunningState(idleReader));
        Assertions.assertFalse(SubPlan.isRecoverableRunningState(finishedTransform));
        Assertions.assertFalse(SubPlan.isRecoverableRunningState(failedReader));
    }

    @Test
    void shouldReadPhysicalStateOnceAndRejectFinishedCoordinator() {
        PhysicalVertex idleReader = mockPhysicalVertex(ExecutionState.FINISHED);
        when(idleReader.getExecutionState())
                .thenReturn(ExecutionState.FINISHED, ExecutionState.FAILED);
        when(idleReader.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED))
                .thenReturn(true);
        Assertions.assertTrue(SubPlan.isRecoverableRunningState(idleReader));
        verify(idleReader, times(1)).getExecutionState();

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Collections.singletonList(mockPhysicalVertex(ExecutionState.RUNNING)),
                            Collections.singletonList(mockPhysicalVertex(ExecutionState.FINISHED)));
            Assertions.assertFalse(subPlan.isCheckpointCoordinatorAlreadyStarted());
        } finally {
            executorService.shutdownNow();
        }
        Assertions.assertFalse(SubPlan.isRecoverableRunningState(mockPhysicalVertex(null)));
    }

    @Test
    void shouldResolveJobToFailedWhenSavepointFailsAndPipelinesCancel() throws Exception {
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            long jobId = 1001L;
            CompletableFuture<PipelineExecutionState> pipeline1Future = new CompletableFuture<>();
            CompletableFuture<PipelineExecutionState> pipeline2Future = new CompletableFuture<>();
            SubPlan pipeline1 = mockSubPlan("pipeline-1", pipeline1Future);
            SubPlan pipeline2 = mockSubPlan("pipeline-2", pipeline2Future);
            doAnswer(
                            invocation -> {
                                pipeline1Future.complete(
                                        new PipelineExecutionState(
                                                1, PipelineStatus.FINISHED, null));
                                return null;
                            })
                    .when(pipeline1)
                    .stopPipelineWithCheckpointFallback();
            doAnswer(
                            invocation -> {
                                pipeline2Future.complete(
                                        new PipelineExecutionState(
                                                2, PipelineStatus.CANCELED, null));
                                return null;
                            })
                    .when(pipeline2)
                    .stopPipelineWithCheckpointFallback();

            PhysicalPlan physicalPlan =
                    newPhysicalPlan(jobId, executorService, Arrays.asList(pipeline1, pipeline2));
            PassiveCompletableFuture<JobResult> jobEndFuture = physicalPlan.initStateFuture();
            physicalPlan.startJob();
            physicalPlan.savepointJob();
            Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, physicalPlan.getJobStatus());

            physicalPlan.savepointFailed("savepoint timed out");

            JobResult jobResult = jobEndFuture.get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(JobStatus.FAILED, jobResult.getStatus());
            Assertions.assertEquals(JobStatus.FAILED, physicalPlan.getJobStatus());
            Assertions.assertEquals("savepoint timed out", jobResult.getError());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldResolveJobToCanceledWhenUserStopsDuringSavepoint() throws Exception {
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            long jobId = 1002L;
            CompletableFuture<PipelineExecutionState> pipelineFuture = new CompletableFuture<>();
            SubPlan pipeline = mockSubPlan("pipeline-1", pipelineFuture);

            PhysicalPlan physicalPlan =
                    newPhysicalPlan(jobId, executorService, Collections.singletonList(pipeline));
            doAnswer(
                            invocation -> {
                                // Simulate JobMaster.savePoint() finally block racing after user
                                // stopJob() cancels the checkpoint coordinator.
                                physicalPlan.savepointFailed("savepoint canceled");
                                pipelineFuture.complete(
                                        new PipelineExecutionState(
                                                1, PipelineStatus.CANCELED, null));
                                return null;
                            })
                    .when(pipeline)
                    .stopPipelineWithCheckpointFallback();

            PassiveCompletableFuture<JobResult> jobEndFuture = physicalPlan.initStateFuture();
            physicalPlan.startJob();
            physicalPlan.savepointJob();
            Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, physicalPlan.getJobStatus());

            physicalPlan.stopJob();

            JobResult jobResult = jobEndFuture.get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(JobStatus.CANCELED, jobResult.getStatus());
            Assertions.assertEquals(JobStatus.CANCELED, physicalPlan.getJobStatus());
        } finally {
            executorService.shutdownNow();
        }
    }

    private PhysicalPlan newPhysicalPlan(
            long jobId, ExecutorService executorService, List<SubPlan> pipelines) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("test-savepoint-job");

        JobImmutableInformation jobImmutableInformation = mock(JobImmutableInformation.class);
        when(jobImmutableInformation.getJobId()).thenReturn(jobId);
        when(jobImmutableInformation.getJobConfig()).thenReturn(jobConfig);

        IMap<Object, Object> runningJobStateIMap =
                nodeEngine
                        .getHazelcastInstance()
                        .getMap("physical-plan-test-running-state-" + UUID.randomUUID());
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine
                        .getHazelcastInstance()
                        .getMap("physical-plan-test-state-timestamps-" + UUID.randomUUID());

        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getExecutorService()).thenReturn(executorService);

        PhysicalPlan physicalPlan =
                new PhysicalPlan(
                        pipelines,
                        executorService,
                        jobImmutableInformation,
                        System.currentTimeMillis(),
                        runningJobStateIMap,
                        runningJobStateTimestampsIMap);
        physicalPlan.setJobMaster(jobMaster);
        return physicalPlan;
    }

    private SubPlan mockSubPlan(
            String name, CompletableFuture<PipelineExecutionState> stateFuture) {
        SubPlan subPlan = mock(SubPlan.class);
        when(subPlan.getPipelineFullName()).thenReturn(name);
        when(subPlan.getCurrPipelineStatus()).thenReturn(PipelineStatus.RUNNING);
        when(subPlan.initStateFuture()).thenReturn(new PassiveCompletableFuture<>(stateFuture));
        return subPlan;
    }

    private SubPlan newSubPlan(
            ExecutorService executorService,
            List<PhysicalVertex> physicalVertexList,
            List<PhysicalVertex> coordinatorVertexList) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("test");

        JobImmutableInformation jobImmutableInformation = mock(JobImmutableInformation.class);
        when(jobImmutableInformation.getJobId()).thenReturn(1L);
        when(jobImmutableInformation.getJobConfig()).thenReturn(jobConfig);

        IMap<Object, Object> runningJobStateIMap =
                nodeEngine
                        .getHazelcastInstance()
                        .getMap("sub-plan-test-running-state-" + UUID.randomUUID());
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine
                        .getHazelcastInstance()
                        .getMap("sub-plan-test-state-timestamps-" + UUID.randomUUID());

        return new SubPlan(
                1,
                1,
                System.currentTimeMillis(),
                physicalVertexList,
                coordinatorVertexList,
                jobImmutableInformation,
                executorService,
                runningJobStateIMap,
                runningJobStateTimestampsIMap,
                Collections.emptyMap());
    }

    private PhysicalVertex mockPhysicalVertex(ExecutionState executionState) {
        PhysicalVertex physicalVertex = mock(PhysicalVertex.class);
        when(physicalVertex.getExecutionState()).thenReturn(executionState);
        return physicalVertex;
    }
}
