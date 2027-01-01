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

using System.Collections.Concurrent;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Runtime.ExecutionGraphs;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Accumulators;

/// <summary>
/// Main accumulator registry which encapsulates user-defined accumulators.
/// </summary>
/// <param name="jobID">The job that the task belongs to.</param>
/// <param name="taskID">The task that the accumulators belong to.</param>
public class AccumulatorRegistry(JobID jobID, ExecutionAttemptID taskID)
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(AccumulatorRegistry));

    protected JobID JobID { get; } = jobID;

    protected ExecutionAttemptID TaskID { get; } = taskID;

    /// <summary>The user-defined accumulators of the task by their names.</summary>
    public IDictionary<string, IAccumulator> UserMap { get; } =
        new ConcurrentDictionary<string, IAccumulator>();

    /// <summary>Creates a snapshot of this accumulator registry.</summary>
    /// <returns>a copy of the accumulators, or null if this fails</returns>
    public AccumulatorSnapshot? GetSnapshot()
    {
        try
        {
            return new AccumulatorSnapshot(JobID, TaskID, UserMap);
        }
        catch (Exception e)
        {
            Log.LogWarning(e, "Failed to copy the accumulators for a snapshot of the task.");
            return null;
        }
    }
}
