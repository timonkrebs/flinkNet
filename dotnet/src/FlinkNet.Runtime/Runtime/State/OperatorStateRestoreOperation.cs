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

using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State.Metainfo;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Implementation of operator state restore operation.
///
/// <para>PORT NOTE: each file is read with its own serializers. Java uses those of the first file for all of
/// them, see <see cref="Heap.StateTable{TKey, TNamespace, TState}"/>.</para>
/// </summary>
internal sealed class OperatorStateRestoreOperation(
    CloseableRegistry closeStreamOnCancelRegistry,
    IDictionary<string, PartitionableListState> registeredOperatorStates,
    IDictionary<string, HeapBroadcastState> registeredBroadcastStates,
    IEnumerable<IOperatorStateHandle?> stateHandles)
{
    internal void Restore()
    {
        foreach (IOperatorStateHandle stateHandle in stateHandles.OfType<IOperatorStateHandle>())
        {
            FSDataInputStream input = stateHandle.OpenInputStream();
            closeStreamOnCancelRegistry.RegisterCloseable(input);
            try
            {
                Restore(input, stateHandle.StateNameToPartitionOffsets);
            }
            finally
            {
                if (closeStreamOnCancelRegistry.UnregisterCloseable(input))
                {
                    IOUtils.CloseQuietly(input);
                }
            }
        }
    }

    private void Restore(
        FSDataInputStream input,
        IReadOnlyDictionary<string, OperatorStateMetaInfo> stateNameToPartitionOffsets)
    {
        var view = new DataInputViewStreamWrapper(input, leaveOpen: true);
        var backendSerializationProxy = new OperatorBackendSerializationProxy();
        backendSerializationProxy.Read(view);
        StateUtil.CheckNotCompressed(backendSerializationProxy.IsUsingStateCompression);

        // Recreate all lists from the meta info
        foreach (StateMetaInfoSnapshot restoredSnapshot in
            backendSerializationProxy.OperatorStateMetaInfoSnapshots)
        {
            var restoredMetaInfo = (RegisteredOperatorStateBackendMetaInfo)
                RegisteredStateMetaInfoBase.FromMetaInfoSnapshot(restoredSnapshot);
            if (!registeredOperatorStates.TryGetValue(
                restoredSnapshot.Name, out PartitionableListState? listState))
            {
                listState = restoredMetaInfo.NewListState();
                registeredOperatorStates.Add(restoredSnapshot.Name, listState);
            }
            if (stateNameToPartitionOffsets.TryGetValue(
                restoredSnapshot.Name, out OperatorStateMetaInfo? metaInfo))
            {
                listState.ReadElements(input, metaInfo.Offsets, restoredMetaInfo);
            }
        }

        // ... and then get back the broadcast state.
        foreach (StateMetaInfoSnapshot restoredSnapshot in
            backendSerializationProxy.BroadcastStateMetaInfoSnapshots)
        {
            var restoredMetaInfo = (RegisteredBroadcastStateBackendMetaInfo)
                RegisteredStateMetaInfoBase.FromMetaInfoSnapshot(restoredSnapshot);
            if (!registeredBroadcastStates.TryGetValue(
                restoredSnapshot.Name, out HeapBroadcastState? broadcastState))
            {
                broadcastState = restoredMetaInfo.NewBroadcastState();
                registeredBroadcastStates.Add(restoredSnapshot.Name, broadcastState);
            }
            if (stateNameToPartitionOffsets.TryGetValue(
                restoredSnapshot.Name, out OperatorStateMetaInfo? metaInfo))
            {
                input.Seek(metaInfo.Offsets[0]);
                broadcastState.ReadElements(view, restoredMetaInfo);
            }
        }
    }
}
