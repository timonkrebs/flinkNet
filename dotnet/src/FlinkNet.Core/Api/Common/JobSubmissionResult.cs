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

/// <summary>The result of submitting a job to a JobManager.</summary>
[Public]
public class JobSubmissionResult
{
    public JobSubmissionResult(JobID jobID)
    {
        // PORT NOTE: Java also takes null, for the results of its old collection executor. That runtime had
        // no JobIDs, and is not ported.
        ArgumentNullException.ThrowIfNull(jobID);
        JobID = jobID;
    }

    /// <summary>The JobID assigned to the job by the Flink runtime.</summary>
    public JobID JobID { get; }

    /// <summary>
    /// Checks if this JobSubmissionResult is also a JobExecutionResult. See
    /// <see cref="GetJobExecutionResult"/> to retrieve the JobExecutionResult.
    /// </summary>
    /// <returns>True if this is a JobExecutionResult, false otherwise</returns>
    public virtual bool IsJobExecutionResult => false;

    /// <summary>Returns the JobExecutionResult if available.</summary>
    /// <returns>The JobExecutionResult</returns>
    /// <exception cref="InvalidCastException">if this is not a JobExecutionResult</exception>
    public virtual JobExecutionResult GetJobExecutionResult() =>
        throw new InvalidCastException("This JobSubmissionResult is not a JobExecutionResult.");
}
