/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using FlinkNet.Annotations;

namespace FlinkNet.Api.Common;

/// <summary>Possible states of a job once it has been accepted by the dispatcher.</summary>
[PublicEvolving]
public enum JobStatus
{
    /// <summary>The job has been received by the Dispatcher, and is waiting for the job manager to receive
    /// leadership and to be created.</summary>
    Initializing,

    /// <summary>Job is newly created, no task has started to run.</summary>
    Created,

    /// <summary>Some tasks are scheduled or running, some may be pending, some may be finished.</summary>
    Running,

    /// <summary>The job has failed and is currently waiting for the cleanup to complete.</summary>
    Failing,

    /// <summary>The job has failed with a non-recoverable task failure.</summary>
    Failed,

    /// <summary>Job is being cancelled.</summary>
    Cancelling,

    /// <summary>Job has been cancelled.</summary>
    Canceled,

    /// <summary>All of the job's tasks have successfully finished.</summary>
    Finished,

    /// <summary>The job is currently undergoing a reset and total restart.</summary>
    Restarting,

    /// <summary>The job has been suspended which means that it has been stopped but not been removed from a
    /// potential HA job store.</summary>
    Suspended,

    /// <summary>The job is currently reconciling and waits for task execution report to recover
    /// state.</summary>
    Reconciling,
}

/// <summary>Operations on <see cref="JobStatus"/>, ported from the Java enum's members.</summary>
[PublicEvolving]
public static class JobStatuses
{
    /// <summary>
    /// Checks whether this state is <i>globally terminal</i>. A globally terminal job is complete and cannot
    /// fail any more and will not be restarted or recovered by another standby master node.
    ///
    /// <para>When a globally terminal state has been reached, all recovery data for the job is dropped from
    /// the high-availability services.</para>
    /// </summary>
    /// <returns>True, if this job status is globally terminal, false otherwise.</returns>
    public static bool IsGloballyTerminalState(this JobStatus status) =>
        status is JobStatus.Failed or JobStatus.Canceled or JobStatus.Finished;

    /// <summary>
    /// Checks whether this state is <i>locally terminal</i>. Locally terminal refers to the state of a job's
    /// execution graph within an executing JobManager. If the execution graph is locally terminal, the
    /// JobManager will not continue executing or recovering the job.
    ///
    /// <para>The only state that is locally terminal, but not globally terminal is
    /// <see cref="JobStatus.Suspended"/>, which is typically entered when the executing JobManager loses its
    /// leader status.</para>
    /// </summary>
    /// <returns>True, if this job status is terminal, false otherwise.</returns>
    public static bool IsTerminalState(this JobStatus status) =>
        status.IsGloballyTerminalState() || status == JobStatus.Suspended;
}
