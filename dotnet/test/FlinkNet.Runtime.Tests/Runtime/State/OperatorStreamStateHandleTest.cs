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

using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

public class OperatorStreamStateHandleTest
{
    [Fact]
    public void TestFixedEnumOrder()
    {
        // Ensure the order / ordinal of all values of enum 'mode' are fixed, as this is used for
        // serialization
        Assert.Equal(0, (int)OperatorStateMode.SplitDistribute);
        Assert.Equal(1, (int)OperatorStateMode.Union);
        Assert.Equal(2, (int)OperatorStateMode.Broadcast);

        // Ensure all enum values are registered and fixed forever by this test
        Assert.Equal(3, Enum.GetValues<OperatorStateMode>().Length);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestEquality()
    {
        OperatorStreamStateHandle handle = NewHandle("a", [0, 8], OperatorStateMode.Union, "x");
        Assert.Equal(handle, NewHandle("a", [0, 8], OperatorStateMode.Union, "x"));
        Assert.Equal(
            handle.GetHashCode(), NewHandle("a", [0, 8], OperatorStateMode.Union, "x").GetHashCode());
        Assert.NotEqual(handle, NewHandle("b", [0, 8], OperatorStateMode.Union, "x"));
        Assert.NotEqual(handle, NewHandle("a", [0, 9], OperatorStateMode.Union, "x"));
        Assert.NotEqual(handle, NewHandle("a", [0, 8], OperatorStateMode.Broadcast, "x"));
        Assert.NotEqual(handle, NewHandle("a", [0, 8], OperatorStateMode.Union, "y"));

        Assert.Equal(new OperatorStateMetaInfo([1, 2], OperatorStateMode.Union), handleMetaInfo([1, 2]));
        Assert.Equal(
            new OperatorStateMetaInfo([1, 2], OperatorStateMode.Union).GetHashCode(),
            handleMetaInfo([1, 2]).GetHashCode());
        Assert.NotEqual(new OperatorStateMetaInfo([1, 2], OperatorStateMode.Union), handleMetaInfo([1]));

        static OperatorStateMetaInfo handleMetaInfo(long[] offsets) => new(offsets, OperatorStateMode.Union);
    }

    /// <summary>Not in Java: the handle passes everything on to the handle of the stream.</summary>
    [Fact]
    public void TestDelegate()
    {
        var streamHandle = new RecordingStateHandle();
        var handle = new OperatorStreamStateHandle(
            new Dictionary<string, OperatorStateMetaInfo>(), streamHandle);
        handle.DiscardState();
        Assert.Equal(1, streamHandle.Discarded);
        Assert.Equal(123, handle.StateSize);
        Assert.Equal(new PhysicalStateHandleID("id"), handle.StreamStateHandleID);
        Assert.Equal("/path", handle.MaybeGetPath()!.ToString());
        Assert.Null(handle.AsBytesIfInMemory());
        using Stream input = handle.OpenInputStream();
        Assert.Equal(7, input.ReadByte());

        var statsCollector = new StateObjectSizeStatsCollector();
        handle.CollectSizeStats(statsCollector);
        Assert.Equal([KeyValuePair.Create(StateObjectLocation.Remote, 123L)], statsCollector.Stats);
    }

    private static OperatorStreamStateHandle NewHandle(
        string stateName, long[] offsets, OperatorStateMode mode, string handleName) =>
        new(
            new Dictionary<string, OperatorStateMetaInfo> { [stateName] = new(offsets, mode) },
            new ByteStreamStateHandle(handleName, [1, 2, 3]));
}
