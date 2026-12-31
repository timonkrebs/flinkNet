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

using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>Creates <see cref="SnapshotResult{T}"/>s.</summary>
public static class SnapshotResult
{
    /// <summary>Returns the result of a snapshot without any state.</summary>
    public static SnapshotResult<T> Empty<T>()
        where T : class, IStateObject => SnapshotResult<T>.EmptyResult;

    /// <summary>Returns a result with the state that is reported to the job manager.</summary>
    public static SnapshotResult<T> Of<T>(T? jobManagerState)
        where T : class, IStateObject => jobManagerState is null ? Empty<T>() : new(jobManagerState, null);

    /// <summary>Returns a result that also has a local copy of the state.</summary>
    public static SnapshotResult<T> WithLocalState<T>(T jobManagerState, T localState)
        where T : class, IStateObject => new(jobManagerState, localState);
}

/// <summary>This class contains the combined results from the snapshot of a state backend: a state object
/// representing the state that will be reported to the Job Manager to acknowledge the checkpoint, and a state
/// object that represents the state for the task-local recovery.</summary>
/// <typeparam name="T">The type of the state objects.</typeparam>
public class SnapshotResult<T> : IStateObject
    where T : class, IStateObject
{
    /// <summary>An singleton instance to represent an empty snapshot result.</summary>
    internal static readonly SnapshotResult<T> EmptyResult = new(null, null);

    /// <summary>Creates a <see cref="SnapshotResult{T}"/> for the given state objects.</summary>
    /// <param name="jobManagerOwnedSnapshot">the state snapshot that will be reported to the job manager to
    /// acknowledge the checkpoint.</param>
    /// <param name="taskLocalSnapshot">the state snapshot that is owned by the task (manager) for local
    /// recovery.</param>
    internal SnapshotResult(T? jobManagerOwnedSnapshot, T? taskLocalSnapshot)
    {
        if (jobManagerOwnedSnapshot is null && taskLocalSnapshot is not null)
        {
            throw new InvalidOperationException(
                "Cannot report local state snapshot without corresponding remote state!");
        }
        JobManagerOwnedSnapshot = jobManagerOwnedSnapshot;
        TaskLocalSnapshot = taskLocalSnapshot;
    }

    /// <summary>The state snapshot that will be reported to the Job Manager to acknowledge the
    /// checkpoint.</summary>
    public T? JobManagerOwnedSnapshot { get; }

    /// <summary>The state snapshot that is owned by the task (manager) for local recovery.</summary>
    public T? TaskLocalSnapshot { get; }

    /// <inheritdoc/>
    public void DiscardState() => IOUtils.RunAll(
        [() => JobManagerOwnedSnapshot?.DiscardState(), () => TaskLocalSnapshot?.DiscardState()]);

    /// <inheritdoc/>
    public long StateSize => JobManagerOwnedSnapshot?.StateSize ?? 0;
}
