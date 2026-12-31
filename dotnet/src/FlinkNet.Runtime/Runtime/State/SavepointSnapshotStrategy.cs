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

using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State;

/// <summary>A <see cref="ISnapshotStrategy{T, TResources}"/> for producing unified savepoints out of a
/// <see cref="IFullSnapshotResources{TKey}"/>.</summary>
/// <typeparam name="TKey">type of the backend keys.</typeparam>
/// <param name="savepointResources">The state to write.</param>
public class SavepointSnapshotStrategy<TKey>(IFullSnapshotResources<TKey> savepointResources)
    : ISnapshotStrategy<IKeyedStateHandle, IFullSnapshotResources<TKey>>
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(SavepointSnapshotStrategy<>));

    /// <inheritdoc/>
    public IFullSnapshotResources<TKey> SyncPrepareResources(long checkpointId) => savepointResources;

    /// <inheritdoc/>
    public SnapshotResultSupplier<IKeyedStateHandle> AsyncSnapshot(
        IFullSnapshotResources<TKey> syncPartResource,
        long checkpointId,
        long timestamp,
        ICheckpointStreamFactory streamFactory,
        CheckpointOptions checkpointOptions)
    {
        if (syncPartResource.MetaInfoSnapshots.Count == 0)
        {
            Log.LogDebug(
                "Asynchronous savepoint performed on empty keyed state at {Timestamp}. Returning null.",
                timestamp);
            return _ => SnapshotResult.Empty<IKeyedStateHandle>();
        }

        return new FullSnapshotAsyncWriter<TKey>(
            SavepointType.Savepoint(SavepointFormatType.Canonical),
            () => streamFactory.CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive),
            syncPartResource).Get;
    }
}
