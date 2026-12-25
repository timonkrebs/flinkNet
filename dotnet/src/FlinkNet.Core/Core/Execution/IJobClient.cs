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
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Configuration;

namespace FlinkNet.Core.Execution;

/// <summary>A client that is scoped to a specific job.</summary>
[PublicEvolving]
public interface IJobClient
{
    /// <summary>The <see cref="JobID"/> that uniquely identifies the job this client is scoped to.</summary>
    JobID JobID { get; }

    /// <summary>Requests the <see cref="JobStatus"/> of the associated job.</summary>
    Task<JobStatus> GetJobStatus();

    /// <summary>Cancels the associated job.</summary>
    Task Cancel();

    /// <summary>
    /// Stops the associated job on Flink cluster.
    ///
    /// <para>Stopping works only for streaming programs. Be aware, that the job might continue to run for a
    /// while after sending the stop command, because after sources stopped to emit data all operators need to
    /// finish processing.</para>
    /// </summary>
    /// <param name="advanceToEndOfEventTime">flag indicating if the source should inject a
    /// <see cref="Watermark.MaxWatermark"/> in the pipeline</param>
    /// <param name="savepointDirectory">directory the savepoint should be written to, or null for
    /// <see cref="CheckpointingOptions.SavepointDirectory"/></param>
    /// <param name="formatType">binary format of the savepoint</param>
    /// <returns>a <see cref="Task{TResult}"/> containing the path where the savepoint is located</returns>
    Task<string> StopWithSavepoint(
        bool advanceToEndOfEventTime, string? savepointDirectory, SavepointFormatType formatType);

    /// <summary>
    /// Triggers a savepoint for the associated job. The savepoint will be written to the given savepoint
    /// directory, or <see cref="CheckpointingOptions.SavepointDirectory"/> if it is null.
    /// </summary>
    /// <param name="savepointDirectory">directory the savepoint should be written to</param>
    /// <param name="formatType">binary format of the savepoint</param>
    /// <returns>a <see cref="Task{TResult}"/> containing the path where the savepoint is located</returns>
    Task<string> TriggerSavepoint(string? savepointDirectory, SavepointFormatType formatType);

    /// <summary>Requests the accumulators of the associated job. Accumulators can be requested while it is
    /// running or after it has finished.</summary>
    Task<IDictionary<string, object?>> GetAccumulators();

    /// <summary>Returns the <see cref="JobExecutionResult">result of the job execution</see> of the submitted
    /// job.</summary>
    Task<JobExecutionResult> GetJobExecutionResult();

    /// <summary>The client reports the heartbeat to the dispatcher for aliveness.</summary>
    void ReportHeartbeat(long expiredTimestamp)
    {
    }
}
