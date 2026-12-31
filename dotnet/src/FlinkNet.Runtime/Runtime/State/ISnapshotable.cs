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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;

namespace FlinkNet.Runtime.State;

/// <summary>Interface for operators that can perform snapshots of their state.</summary>
/// <typeparam name="T">Generic type of the state object that is created as handle to snapshots.</typeparam>
[Internal]
public interface ISnapshotable<T>
    where T : IStateObject
{
    /// <summary>
    /// Operation that writes a snapshot into a stream that is provided by the given
    /// <see cref="ICheckpointStreamFactory"/> and returns a <see cref="IRunnableFuture{T}"/> that gives a
    /// state handle to the snapshot. It is up to the implementation if the operation is performed synchronous
    /// or asynchronous. In the later case, the returned future must be run before obtaining the handle.
    /// </summary>
    /// <param name="checkpointId">The ID of the checkpoint.</param>
    /// <param name="timestamp">The timestamp of the checkpoint.</param>
    /// <param name="streamFactory">The factory that we can use for writing our state to streams.</param>
    /// <param name="checkpointOptions">Options for how to perform this checkpoint.</param>
    /// <returns>A runnable future that will yield a state object.</returns>
    IRunnableFuture<T> Snapshot(
        long checkpointId,
        long timestamp,
        ICheckpointStreamFactory streamFactory,
        CheckpointOptions checkpointOptions);
}
