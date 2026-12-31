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
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;

namespace FlinkNet.Tests.TestUtils;

/// <summary>A handle with state in memory that counts what happens to it.</summary>
/// <param name="data">The state.</param>
internal sealed class CountingStateHandle(params byte[] data) : IStreamStateHandle
{
    private readonly ByteStreamStateHandle _handle = new(Guid.NewGuid().ToString(), data);

    /// <summary>Is called instead of opening a stream, for example to fail.</summary>
    public Func<FSDataInputStream>? OnOpen { get; init; }

    public int Opened { get; private set; }

    public int Discarded { get; private set; }

    public long StateSize => _handle.StateSize;

    public PhysicalStateHandleID StreamStateHandleID => _handle.StreamStateHandleID;

    public FSDataInputStream OpenInputStream()
    {
        Opened++;
        return OnOpen?.Invoke() ?? _handle.OpenInputStream();
    }

    public byte[]? AsBytesIfInMemory() => null;

    public void DiscardState() => Discarded++;

    public void CollectSizeStats(StateObjectSizeStatsCollector collector) =>
        _handle.CollectSizeStats(collector);
}
