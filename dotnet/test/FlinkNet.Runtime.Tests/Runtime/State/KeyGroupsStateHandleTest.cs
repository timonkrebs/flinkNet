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
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>A test for <see cref="KeyGroupsStateHandle"/></summary>
public class KeyGroupsStateHandleTest
{
    [Fact]
    public void TestNonEmptyIntersection()
    {
        var offsets = new KeyGroupRangeOffsets(0, 7);
        var streamHandle = new ByteStreamStateHandle("test", new byte[10]);
        var handle = new KeyGroupsStateHandle(offsets, streamHandle);

        var expectedRange = new KeyGroupRange(0, 3);
        var newHandle = Assert.IsType<KeyGroupsStateHandle>(handle.GetIntersection(expectedRange));
        Assert.Equal(streamHandle, newHandle.DelegateStateHandle);
        Assert.True(expectedRange.Equals(newHandle.KeyGroupRange));
        Assert.Equal(handle.StateHandleId, newHandle.StateHandleId);
    }

    [Fact]
    public void TestEmptyIntersection()
    {
        var handle = new KeyGroupsStateHandle(
            new KeyGroupRangeOffsets(0, 7), new ByteStreamStateHandle("test", new byte[10]));

        // return null if the keygroup intersection is empty.
        Assert.Null(handle.GetIntersection(new KeyGroupRange(8, 11)));
    }

    [Fact]
    public void TestCollectSizeStats()
    {
        var handle = new KeyGroupsStateHandle(
            new KeyGroupRangeOffsets(0, 7), new ByteStreamStateHandle("name", new byte[5]));
        var statsCollector = new StateObjectSizeStatsCollector();
        handle.CollectSizeStats(statsCollector);
        Assert.Equal([KeyValuePair.Create(StateObjectLocation.LocalMemory, 5L)], statsCollector.Stats);
    }

    /// <summary>Not in Java: a savepoint remains a savepoint.</summary>
    [Fact]
    public void TestIntersectionOfSavepoint()
    {
        var handle = new KeyGroupsSavepointStateHandle(
            new KeyGroupRangeOffsets(0, 7), new ByteStreamStateHandle("test", new byte[10]));
        Assert.IsType<KeyGroupsSavepointStateHandle>(handle.GetIntersection(new KeyGroupRange(3, 12)));
        Assert.Null(handle.GetIntersection(new KeyGroupRange(8, 11)));
    }
    /// <summary>Not in Java: the handle passes everything on to the handle of the stream.</summary>
    [Fact]
    public void TestDelegate()
    {
        var streamHandle = new RecordingStateHandle();
        KeyGroupsStateHandle[] handles =
        [
            new(new KeyGroupRangeOffsets(0, 7), streamHandle),
            new KeyGroupsSavepointStateHandle(new KeyGroupRangeOffsets(0, 7), streamHandle),
        ];
        foreach (KeyGroupsStateHandle handle in handles)
        {
            streamHandle.Discarded = 0;
            handle.DiscardState();
            Assert.Equal(1, streamHandle.Discarded);
            Assert.Equal(123, handle.StateSize);
            Assert.Equal(123, handle.CheckpointedSize);
            Assert.Equal(new PhysicalStateHandleID("id"), handle.StreamStateHandleID);
            Assert.Equal(new Path("/path"), handle.MaybeGetPath());
            Assert.Null(handle.AsBytesIfInMemory());
            using FSDataInputStream input = handle.OpenInputStream();
            Assert.Equal(7, input.ReadByte());

            var statsCollector = new StateObjectSizeStatsCollector();
            handle.CollectSizeStats(statsCollector);
            Assert.Equal([KeyValuePair.Create(StateObjectLocation.Remote, 123L)], statsCollector.Stats);
        }
    }

    /// <summary>Not in Java: handles are compared by the state they refer to, not by their ID.</summary>
    [Fact]
    public void TestEquality()
    {
        static KeyGroupsStateHandle NewHandle(long offset = 5, string name = "a") =>
            new(new KeyGroupRangeOffsets(1, 2, [0, offset]), new ByteStreamStateHandle(name, [1]));

        static KeyGroupsSavepointStateHandle NewSavepoint(long offset = 5) =>
            new(new KeyGroupRangeOffsets(1, 2, [0, offset]), new ByteStreamStateHandle("a", [1]));

        KeyGroupsStateHandle handle = NewHandle();
        Assert.Equal(NewHandle(), handle);
        Assert.Equal(NewHandle().GetHashCode(), handle.GetHashCode());
        Assert.NotEqual(NewHandle(offset: 6), handle);
        Assert.NotEqual(NewHandle(name: "b"), handle);
        Assert.False(handle.Equals("a"));

        Assert.Equal(NewSavepoint(), NewSavepoint());
        Assert.Equal(NewSavepoint().GetHashCode(), NewSavepoint().GetHashCode());
        Assert.NotEqual(NewSavepoint(offset: 6), NewSavepoint());
        Assert.False(NewSavepoint().Equals(handle));

        Assert.Equal(
            "KeyGroupsStateHandle{groupRangeOffsets=KeyGroupRangeOffsets{keyGroupRange=KeyGroupRange{"
                + "startKeyGroup=1, endKeyGroup=2}, offsets=[0, 5]}, stateHandle=ByteStreamStateHandle{"
                + "handleName='a', dataBytes=1}}",
            handle.ToString());
        Assert.StartsWith("KeyGroupsSavepointStateHandle{", NewSavepoint().ToString());
    }

    /// <summary>Not in Java: a restored handle keeps its ID.</summary>
    [Fact]
    public void TestRestore()
    {
        var id = new StateHandleID("id");
        KeyGroupsStateHandle handle = KeyGroupsStateHandle.Restore(
            new KeyGroupRangeOffsets(1, 2), new ByteStreamStateHandle("a", [1]), id);
        Assert.Equal(id, handle.StateHandleId);
        Assert.Throws<ArgumentNullException>(() => new KeyGroupsStateHandle(null!, handle));
        Assert.Throws<ArgumentNullException>(
            () => new KeyGroupsStateHandle(new KeyGroupRangeOffsets(1, 2), null!));
    }
}

/// <summary>A handle that remembers whether it was discarded.</summary>
internal sealed class RecordingStateHandle : IStreamStateHandle
{
    public int Discarded { get; set; }

    public long StateSize => 123;

    public PhysicalStateHandleID StreamStateHandleID => new("id");

    public FSDataInputStream OpenInputStream() => new ByteStreamStateHandle("id", [7]).OpenInputStream();

    public byte[]? AsBytesIfInMemory() => null;

    public Path? MaybeGetPath() => new("/path");

    public void DiscardState() => Discarded++;

    public void CollectSizeStats(StateObjectSizeStatsCollector collector) =>
        collector.Add(StateObjectLocation.Remote, StateSize);
}
