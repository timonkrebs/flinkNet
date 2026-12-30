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

using System.Diagnostics;
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;

namespace FlinkNet.Runtime.State;

/// <summary>An asynchronous writer that can write a full snapshot/savepoint from a
/// <see cref="IFullSnapshotResources{TKey}"/>. For the format, see
/// <see cref="Restore.FullSnapshotRestoreOperation{TKey}"/>.</summary>
/// <typeparam name="TKey">type of the backend keys.</typeparam>
/// <param name="snapshotType">Whether this is a savepoint.</param>
/// <param name="checkpointStreamSupplier">Supplier for the stream into which we write the snapshot.</param>
/// <param name="snapshotResources">The state to write.</param>
public class FullSnapshotAsyncWriter<TKey>(
    ISnapshotType snapshotType,
    Func<CheckpointStateOutputStream> checkpointStreamSupplier,
    IFullSnapshotResources<TKey> snapshotResources)
{
    /// <summary>Writes the snapshot. This is a <see cref="SnapshotResultSupplier{T}"/>.</summary>
    public SnapshotResult<IKeyedStateHandle> Get(CloseableRegistry snapshotCloseableRegistry)
    {
        var keyGroupRangeOffsets = new KeyGroupRangeOffsets(snapshotResources.KeyGroupRange);
        CheckpointStateOutputStream checkpointStream = checkpointStreamSupplier();
        snapshotCloseableRegistry.RegisterCloseable(checkpointStream);
        WriteSnapshotToOutputStream(checkpointStream, keyGroupRangeOffsets, snapshotCloseableRegistry);
        if (!snapshotCloseableRegistry.UnregisterCloseable(checkpointStream))
        {
            throw new IOException("Stream is already unregistered/closed.");
        }

        IStreamStateHandle? streamStateHandle = checkpointStream.CloseAndGetHandle();
        return SnapshotResult.Of<IKeyedStateHandle>(
            streamStateHandle is null
                ? null
                : snapshotType.IsSavepoint
                    ? new KeyGroupsSavepointStateHandle(keyGroupRangeOffsets, streamStateHandle)
                    : new KeyGroupsStateHandle(keyGroupRangeOffsets, streamStateHandle));
    }

    private void WriteSnapshotToOutputStream(
        CheckpointStateOutputStream checkpointStream,
        KeyGroupRangeOffsets keyGroupRangeOffsets,
        CloseableRegistry snapshotCloseableRegistry)
    {
        var outputView = new DataOutputViewStreamWrapper(checkpointStream, leaveOpen: true);
        new KeyedBackendSerializationProxy(
            snapshotResources.KeySerializer.SnapshotConfiguration(),
            snapshotResources.MetaInfoSnapshots,
            compression: false).Write(outputView);
        using IKeyValueStateIterator kvStateIterator = snapshotResources.CreateKVStateIterator();
        WriteKVStateData(
            kvStateIterator, checkpointStream, outputView, keyGroupRangeOffsets, snapshotCloseableRegistry);
    }

    private static void WriteKVStateData(
        IKeyValueStateIterator mergeIterator,
        CheckpointStateOutputStream checkpointStream,
        DataOutputViewStreamWrapper outputView,
        KeyGroupRangeOffsets keyGroupRangeOffsets,
        CloseableRegistry snapshotCloseableRegistry)
    {
        if (!mergeIterator.IsValid)
        {
            return;
        }

        // write k/v pairs ordered by (key-group, kv-state), thereby tracking key-group offsets.
        // begin first key-group by recording the offset
        keyGroupRangeOffsets.SetKeyGroupOffset(mergeIterator.KeyGroup, checkpointStream.GetPos());
        outputView.WriteShort(mergeIterator.KvStateId);
        do
        {
            byte[] key = mergeIterator.Key;
            byte[] value = mergeIterator.Value;
            Debug.Assert(
                !FullSnapshotUtil.HasMetaDataFollowsFlag(key), "The first bit of a key must not be used.");
            mergeIterator.Next();

            bool isLastOfKeyGroup = !mergeIterator.IsValid || mergeIterator.IsNewKeyGroup;
            if (isLastOfKeyGroup || mergeIterator.IsNewKeyValueState)
            {
                // be cooperative and check for cancellation from time to time in the hot loop
                CheckCancelled(snapshotCloseableRegistry);

                // set signal in first key byte that meta data will follow in the stream after this k/v pair
                FullSnapshotUtil.SetMetaDataFollowsFlagInKey(key);
            }

            PrimitiveArraySerializer<byte>.Instance.Serialize(key, outputView);
            PrimitiveArraySerializer<byte>.Instance.Serialize(value, outputView);

            // write meta data if we have to
            if (isLastOfKeyGroup)
            {
                outputView.WriteShort(FullSnapshotUtil.EndOfKeyGroupMark);
                if (mergeIterator.IsValid)
                {
                    // begin new key-group
                    keyGroupRangeOffsets.SetKeyGroupOffset(mergeIterator.KeyGroup, checkpointStream.GetPos());
                    outputView.WriteShort(mergeIterator.KvStateId);
                }
            }
            else if (mergeIterator.IsNewKeyValueState)
            {
                outputView.WriteShort(mergeIterator.KvStateId);
            }
        }
        while (mergeIterator.IsValid);
    }

    /// <summary>PORT NOTE: Java checks here whether the thread was interrupted. See
    /// <see cref="Concurrent.IRunnableFuture{T}.Cancel"/>.</summary>
    private static void CheckCancelled(CloseableRegistry snapshotCloseableRegistry)
    {
        if (snapshotCloseableRegistry.IsClosed)
        {
            throw new OperationCanceledException("The snapshot was cancelled.");
        }
    }
}
