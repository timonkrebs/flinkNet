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
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Core.Execution;

/// <summary>
/// The <see cref="JobExecutionResult"/> returned by a context environment when executing a job in detached
/// mode.
/// </summary>
[Internal]
public sealed class DetachedJobExecutionResult(JobID jobID) : JobExecutionResult(jobID, TimeSpan.Zero, null)
{
    public const string DetachedMessage = "Job was submitted in detached mode. ";

    public const string EagerFunctionMessage =
        "Please make sure your program doesn't call "
            + "an eager execution function [collect, print, printToErr, count]. ";

    public const string JobResultMessage =
        "Results of job execution, such as accumulators, runtime, etc. are not available. ";

    public override TimeSpan NetRuntime =>
        throw new InvalidProgramException(DetachedMessage + JobResultMessage);

    public override T? GetAccumulatorResult<T>(string accumulatorName)
        where T : default =>
        throw new InvalidProgramException(DetachedMessage + JobResultMessage + EagerFunctionMessage);

    public override IDictionary<string, object?> GetAllAccumulatorResults() =>
        throw new InvalidProgramException(DetachedMessage + JobResultMessage);

    public override bool IsJobExecutionResult => false;

    public override string ToString() => "Job has been submitted with JobID " + JobID;
}
