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

using System.Collections;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.State;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Reads the state that an operator has written itself.
///
/// <para>PORT NOTE: Java closes the last stream as soon as it finds out that there is no further partition.
/// In the port, it stays open until the operator is initialized. Otherwise, methods such as
/// <see cref="Enumerable.Single{TSource}(IEnumerable{TSource})"/> would only return a closed stream.</para>
/// </summary>
internal static class RawStateInputs
{
    /// <summary>Returns the partitions of the raw operator state.</summary>
    public static ICloseableIterable<StatePartitionStreamProvider> Of(
        IReadOnlyCollection<IOperatorStateHandle> stateHandles) =>
        new Partitions<StatePartitionStreamProvider>(reader => ReadPartitions(stateHandles, reader));

    /// <summary>Returns the key groups of the raw keyed state.</summary>
    public static ICloseableIterable<KeyGroupStatePartitionStreamProvider> Of(
        IReadOnlyCollection<KeyGroupsStateHandle> stateHandles) =>
        new Partitions<KeyGroupStatePartitionStreamProvider>(reader => ReadKeyGroups(stateHandles, reader));

    private static IEnumerable<StatePartitionStreamProvider> ReadPartitions(
        IReadOnlyCollection<IOperatorStateHandle> stateHandles, PartitionReader reader)
    {
        foreach (IOperatorStateHandle stateHandle in stateHandles)
        {
            // there is only a single named state in raw
            OperatorStateMetaInfo? metaInfo = stateHandle.StateNameToPartitionOffsets.GetValueOrDefault(
                DefaultOperatorStateBackend.DefaultOperatorStateName);
            foreach (long offset in metaInfo?.Offsets ?? [])
            {
                yield return reader.TrySeek(stateHandle, offset, out IOException? failure) is { } stream
                    ? new StatePartitionStreamProvider(stream)
                    : new StatePartitionStreamProvider(failure!);
            }
        }
    }

    private static IEnumerable<KeyGroupStatePartitionStreamProvider> ReadKeyGroups(
        IReadOnlyCollection<KeyGroupsStateHandle> stateHandles, PartitionReader reader)
    {
        foreach (KeyGroupsStateHandle stateHandle in stateHandles)
        {
            foreach ((int keyGroup, long offset) in stateHandle.GroupRangeOffsets)
            {
                if (offset == KeyedStateCheckpointOutputStream.NoOffsetSet)
                {
                    continue;
                }
                yield return reader.TrySeek(stateHandle, offset, out IOException? failure) is { } stream
                    ? new KeyGroupStatePartitionStreamProvider(stream, keyGroup)
                    : new KeyGroupStatePartitionStreamProvider(failure!, keyGroup);
            }
        }
    }

    private sealed class Partitions<T>(Func<PartitionReader, IEnumerable<T>> read) : ICloseableIterable<T>
    {
        private readonly CloseableRegistry _closeableRegistry = new();

        public IEnumerator<T> GetEnumerator() =>
            read(new PartitionReader(_closeableRegistry)).GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        /// <summary>Closes the streams of all iterators.</summary>
        public void Dispose() => _closeableRegistry.Dispose();
    }

    /// <summary>Opens one stream after the other.</summary>
    private sealed class PartitionReader(CloseableRegistry closeableRegistry)
    {
        private IStreamStateHandle? _currentStateHandle;

        private FSDataInputStream? _currentStream;

        /// <summary>Returns the stream at the start of a partition, or null with the reason.</summary>
        public FSDataInputStream? TrySeek(
            IStreamStateHandle stateHandle, long offset, out IOException? failure)
        {
            try
            {
                if (!ReferenceEquals(stateHandle, _currentStateHandle))
                {
                    CloseCurrentStream();
                    _currentStateHandle = stateHandle;
                }
                FSDataInputStream stream = _currentStream ??= Open(stateHandle);
                stream.Seek(offset);
                failure = null;
                return stream;
            }
            catch (IOException e)
            {
                failure = e;
                return null;
            }
        }

        private FSDataInputStream Open(IStreamStateHandle stateHandle)
        {
            FSDataInputStream stream = stateHandle.OpenInputStream();
            closeableRegistry.RegisterCloseable(stream);
            return stream;
        }

        private void CloseCurrentStream()
        {
            if (closeableRegistry.UnregisterCloseable(_currentStream))
            {
                IOUtils.CloseQuietly(_currentStream);
            }
            _currentStream = null;
        }
    }
}
