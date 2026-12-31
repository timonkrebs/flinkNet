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
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;

namespace FlinkNet.Runtime.State;

/// <summary>Interface for different snapshot approaches in state backends. Implementing classes should
/// ideally be stateless or at least threadsafe, i.e. this is a functional interface and is can be called in
/// parallel by multiple checkpoints.</summary>
/// <typeparam name="T">type of the generated state object that represents the result of the snapshot
/// operation.</typeparam>
/// <typeparam name="TResources">type of the generated snapshot resources.</typeparam>
[Internal]
public interface ISnapshotStrategy<T, TResources>
    where T : class, IStateObject
    where TResources : ISnapshotResources
{
    /// <summary>Performs the synchronous part of the snapshot. It returns resources which can be later on
    /// used in the asynchronous part.</summary>
    /// <param name="checkpointId">The ID of the checkpoint.</param>
    /// <returns>Resources needed to finish the snapshot.</returns>
    TResources SyncPrepareResources(long checkpointId);

    /// <summary>Operation that writes a snapshot into a stream that is provided by the given
    /// <see cref="ICheckpointStreamFactory"/> and returns a <see cref="SnapshotResultSupplier{T}"/> that
    /// gives a state handle to the snapshot.</summary>
    /// <param name="syncPartResource">The resources that <see cref="SyncPrepareResources"/> has
    /// returned.</param>
    /// <param name="checkpointId">The ID of the checkpoint.</param>
    /// <param name="timestamp">The timestamp of the checkpoint.</param>
    /// <param name="streamFactory">The factory that we can use for writing our state to streams.</param>
    /// <param name="checkpointOptions">Options for how to perform this checkpoint.</param>
    /// <returns>A supplier that will yield a state object.</returns>
    SnapshotResultSupplier<T> AsyncSnapshot(
        TResources syncPartResource,
        long checkpointId,
        long timestamp,
        ICheckpointStreamFactory streamFactory,
        CheckpointOptions checkpointOptions);
}

/// <summary>A supplier for a <see cref="SnapshotResult{T}"/> with an access to a
/// <see cref="CloseableRegistry"/> for io tasks that need to be registered when cancelling the async
/// part.</summary>
/// <typeparam name="T">type of the generated state object that represents the result of the snapshot
/// operation.</typeparam>
/// <param name="snapshotCloseableRegistry">A registry for io tasks to close on cancel.</param>
public delegate SnapshotResult<T> SnapshotResultSupplier<T>(CloseableRegistry snapshotCloseableRegistry)
    where T : class, IStateObject;

/// <summary>Mutable state snapshot, which is released once the snapshot is written.</summary>
[Internal]
public interface ISnapshotResources
{
    /// <summary>Cleans up the underlying snapshot resources.</summary>
    void Release();
}
