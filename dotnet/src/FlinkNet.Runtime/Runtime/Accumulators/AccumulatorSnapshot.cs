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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Runtime.ExecutionGraphs;

namespace FlinkNet.Runtime.Accumulators;

/// <summary>
/// This class encapsulates a map of accumulators for a single task. It is used for the transfer from
/// TaskManagers to the JobManager and from the JobManager to the Client.
///
/// <para>PORT NOTE: it has copies of the accumulators. Java serializes them.</para>
/// </summary>
public class AccumulatorSnapshot
{
    /// <param name="jobID">The job that the task belongs to.</param>
    /// <param name="executionAttemptID">The task.</param>
    /// <param name="userAccumulators">The accumulators of the task, which are copied.</param>
    public AccumulatorSnapshot(
        JobID jobID,
        ExecutionAttemptID executionAttemptID,
        IEnumerable<KeyValuePair<string, IAccumulator>> userAccumulators)
    {
        JobID = jobID;
        ExecutionAttemptID = executionAttemptID;
        UserAccumulators = userAccumulators.ToDictionary(
            accumulator => accumulator.Key, accumulator => accumulator.Value.CloneUntyped());
    }

    public JobID JobID { get; }

    public ExecutionAttemptID ExecutionAttemptID { get; }

    /// <summary>The user-defined accumulators by their names.</summary>
    public IReadOnlyDictionary<string, IAccumulator> UserAccumulators { get; }
}
