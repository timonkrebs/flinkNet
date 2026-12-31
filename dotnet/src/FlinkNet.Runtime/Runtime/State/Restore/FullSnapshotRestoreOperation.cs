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
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State.Restore;

/// <summary>
/// The procedure of restoring state from a savepoint written with the unified binary format. All state
/// backends should support restoring from that format.
///
/// <para>The format was adopted from the RocksDB state backend. It is as follows:</para>
///
/// <code>
///                    +-------------------------------------------------------------+
///                    |                Keyed Backend Meta Information               |
///  Meta Information  +--------------------+-----+----------------------------------+
///                    |    State Meta 0    | ... |           State Meta M           |
///                    +-------------------------------------------------------------+
///                    |                       State ID (short)                      |
///  State 0           +--------------------+-----+----------------------------------+
///                    | State (K,V) pair 0 | ... | State (K,V) pair X (flipped MSB) |
///                    +--------------------+-----+----------------------------------+
///                    |                       State ID (short)                      |
///  State 1           +--------------------+-----+----------------------------------+
///                    | State (K,V) pair 0 | ... | State (K,V) pair X (flipped MSB) |
///                    +--------------------+-----+----------------------------------+
///                    |                       State ID (short)                      |
///                    +--------------------+-----+----------------------------------+
///  State M           | State (K,V) pair 0 | ... | State (K,V) pair X (flipped MSB) |
///                    +--------------------+-----+----------------------------------+
///                    |                END_OF_KEY_GROUP_MARK (0xFFFF)               |
///                    +-------------------------------------------------------------+
/// </code>
///
/// <para>Additionally the format of the (K,V) pairs differs slightly depending on the type of the state
/// object:</para>
///
/// <code>
/// +------------------+-------------------------------------+
/// |    ValueState    |    [CompositeKey(KG, K, NS), SV]    |
/// |------------------+-------------------------------------+
/// |    ListState     |    [CompositeKey(KG, K, NS), SV]    |
/// +------------------+-------------------------------------+
/// |     MapState     | [CompositeKey(KG, K, NS) :: UK, UV] |
/// +------------------+-------------------------------------+
/// | AggregatingState |    [CompositeKey(KG, K, NS), SV]    |
/// +------------------+-------------------------------------+
/// |   ReducingState  |    [CompositeKey(KG, K, NS), SV]    |
/// |                  +-------------------------------------+
/// |                  |    [CompositeKey(KG, K, NS), SV]    |
/// +------------------+-------------------------------------+
/// |      Timers      |    [KG :: TS :: K :: NS, (empty)]   |
/// +------------------+-------------------------------------+
/// </code>
///
/// <para>For detailed information see FLIP-41: https://cwiki.apache.org/confluence/x/VJDiBg</para>
/// </summary>
/// <typeparam name="TKey">The data type of the key.</typeparam>
/// <param name="keyGroupRange">The key groups of the backend.</param>
/// <param name="restoreStateHandles">The savepoint.</param>
/// <param name="keySerializerProvider">The new serializer of the key, which is compared to the one of the
/// savepoint.</param>
/// <param name="cancelStreamRegistry">Stops the reading when it is closed.</param>
[Internal]
public sealed class FullSnapshotRestoreOperation<TKey>(
    KeyGroupRange keyGroupRange,
    IEnumerable<IKeyedStateHandle> restoreStateHandles,
    StateSerializerProvider<TKey> keySerializerProvider,
    CloseableRegistry cancelStreamRegistry)
{
    private static readonly ILogger Log =
        FlinkLogging.CreateLogger(typeof(FullSnapshotRestoreOperation<>));

    private bool _isKeySerializerCompatibilityChecked;

    /// <summary>Restores the state, while the caller iterates over the result.</summary>
    /// <remarks>PORT NOTE: in Java, closing the registry does not stop the reading of a savepoint, only the
    /// one of a checkpoint.</remarks>
    public IEnumerable<SavepointRestoreResult> Restore()
    {
        foreach (IKeyedStateHandle keyedStateHandle in restoreStateHandles)
        {
            if (keyedStateHandle is not KeyGroupsStateHandle groupsStateHandle)
            {
                throw StateUtil.NewUnexpectedStateHandleException(
                    typeof(KeyGroupsStateHandle), keyedStateHandle.GetType());
            }

            FSDataInputStream inputStream = groupsStateHandle.OpenInputStream();
            cancelStreamRegistry.RegisterCloseable(inputStream);
            try
            {
                var inputView = new DataInputViewStreamWrapper(inputStream, leaveOpen: true);
                KeyedBackendSerializationProxy serializationProxy =
                    KeyedBackendSerializationProxy.ReadAndCheckKeySerializer(
                        inputView, keySerializerProvider, ref _isKeySerializerCompatibilityChecked);
                yield return new SavepointRestoreResult(
                    serializationProxy.StateMetaInfoSnapshots,
                    ReadKeyGroups(groupsStateHandle, inputStream, inputView));
            }
            finally
            {
                if (cancelStreamRegistry.UnregisterCloseable(inputStream))
                {
                    IOUtils.CloseQuietly(inputStream);
                }
            }
        }
    }

    private IEnumerable<KeyGroup> ReadKeyGroups(
        KeyGroupsStateHandle stateHandle, FSDataInputStream inputStream, IDataInputView inputView)
    {
        Log.LogInformation("Starting to restore from state handle: {StateHandle}.", stateHandle);
        foreach ((int keyGroup, long offset) in stateHandle.GroupRangeOffsets)
        {
            // Check that restored key groups all belong to the backend
            if (!keyGroupRange.Contains(keyGroup))
            {
                throw new InvalidOperationException("The key group must belong to the backend");
            }

            if (offset != 0)
            {
                inputStream.Seek(offset);
                yield return new KeyGroup(keyGroup, ReadKeyGroupEntries(inputView));
            }
            else
            {
                yield return new KeyGroup(keyGroup, []);
            }
        }
        Log.LogInformation("Finished restoring from state handle: {StateHandle}.", stateHandle);
    }

    private static IEnumerable<KeyGroupEntry> ReadKeyGroupEntries(IDataInputView inputView)
    {
        int currentKvStateId = inputView.ReadUnsignedShort();
        while (currentKvStateId != FullSnapshotUtil.EndOfKeyGroupMark)
        {
            byte[] key = PrimitiveArraySerializer<byte>.Instance.Deserialize(inputView);
            byte[] value = PrimitiveArraySerializer<byte>.Instance.Deserialize(inputView);
            int entryStateId = currentKvStateId;
            if (FullSnapshotUtil.HasMetaDataFollowsFlag(key))
            {
                // clear the signal bit in the key to make it ready for insertion again
                FullSnapshotUtil.ClearMetaDataFollowsFlag(key);
                currentKvStateId = inputView.ReadUnsignedShort();
            }
            yield return new KeyGroupEntry(entryStateId, key, value);
        }
    }
}
