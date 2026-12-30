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

using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;

namespace FlinkNet.Runtime.State;

/// <summary>Snapshot strategy for this backend.</summary>
internal sealed class DefaultOperatorStateBackendSnapshotStrategy(
    IDictionary<string, PartitionableListState> registeredOperatorStates,
    IDictionary<string, HeapBroadcastState> registeredBroadcastStates)
    : ISnapshotStrategy<
        IOperatorStateHandle,
        DefaultOperatorStateBackendSnapshotStrategy.DefaultOperatorStateBackendSnapshotResources>
{
    /// <inheritdoc/>
    /// <remarks>Eagerly creates deep copies of the list and the broadcast states (if any) in the synchronous
    /// phase, so that we can use them in the async writing.</remarks>
    public DefaultOperatorStateBackendSnapshotResources SyncPrepareResources(long checkpointId) => new(
        [.. registeredOperatorStates.Values.Select(listState => listState.DeepCopyUntyped())],
        [.. registeredBroadcastStates.Values.Select(broadcastState => broadcastState.DeepCopyUntyped())]);

    /// <inheritdoc/>
    public SnapshotResultSupplier<IOperatorStateHandle> AsyncSnapshot(
        DefaultOperatorStateBackendSnapshotResources syncPartResource,
        long checkpointId,
        long timestamp,
        ICheckpointStreamFactory streamFactory,
        CheckpointOptions checkpointOptions)
    {
        PartitionableListState[] operatorStates = syncPartResource.OperatorStatesDeepCopies;
        HeapBroadcastState[] broadcastStates = syncPartResource.BroadcastStatesDeepCopies;
        if (operatorStates.Length == 0 && broadcastStates.Length == 0)
        {
            return _ => SnapshotResult.Empty<IOperatorStateHandle>();
        }

        return snapshotCloseableRegistry =>
        {
            CheckpointStateOutputStream localOut =
                streamFactory.CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive);
            snapshotCloseableRegistry.RegisterCloseable(localOut);

            // write the registered operator state infos and the registered broadcast operator state infos in
            // the checkpoint stream ...
            new OperatorBackendSerializationProxy(
                    Array.ConvertAll(operatorStates, state => state.UntypedStateMetaInfo.Snapshot()),
                    Array.ConvertAll(broadcastStates, state => state.UntypedStateMetaInfo.Snapshot()),
                    compression: false)
                .Write(new DataOutputViewStreamWrapper(localOut, leaveOpen: true));

            // ... and then go for the states ...

            // we put BOTH normal and broadcast state metadata here
            var writtenStatesMetaData = new Dictionary<string, OperatorStateMetaInfo>();
            foreach (PartitionableListState state in operatorStates)
            {
                long[] partitionOffsets = state.Write(localOut);
                RegisteredOperatorStateBackendMetaInfo metaInfo = state.UntypedStateMetaInfo;
                writtenStatesMetaData.Add(
                    metaInfo.Name, new OperatorStateMetaInfo(partitionOffsets, metaInfo.AssignmentMode));
            }

            // ... and the broadcast states themselves ...
            foreach (HeapBroadcastState state in broadcastStates)
            {
                long[] partitionOffsets = [state.Write(localOut)];
                RegisteredBroadcastStateBackendMetaInfo metaInfo = state.UntypedStateMetaInfo;
                writtenStatesMetaData.Add(
                    metaInfo.Name, new OperatorStateMetaInfo(partitionOffsets, metaInfo.AssignmentMode));
            }

            // ... and, finally, create the state handle.
            if (!snapshotCloseableRegistry.UnregisterCloseable(localOut))
            {
                throw new IOException("Stream was already unregistered.");
            }
            return SnapshotResult.Of<IOperatorStateHandle>(
                localOut.CloseAndGetHandle() is { } stateHandle
                    ? new OperatorStreamStateHandle(writtenStatesMetaData, stateHandle)
                    : null);
        };
    }

    /// <summary>The copies of all states.</summary>
    internal sealed record DefaultOperatorStateBackendSnapshotResources(
        PartitionableListState[] OperatorStatesDeepCopies, HeapBroadcastState[] BroadcastStatesDeepCopies)
        : ISnapshotResources
    {
        public void Release()
        {
        }
    }
}
