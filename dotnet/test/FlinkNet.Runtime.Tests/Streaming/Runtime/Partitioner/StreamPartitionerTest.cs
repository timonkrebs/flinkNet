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

using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Partitioner;

/// <summary>Tests for different <see cref="StreamPartitioner"/> implementations.</summary>
public abstract class StreamPartitionerTest(
    StreamPartitioner partitioner,
    string name,
    SubtaskStateMapper upstreamMapper,
    SubtaskStateMapper downstreamMapper,
    bool isPointwise = false)
{
    private protected StreamPartitioner StreamPartitioner { get; } = partitioner;

    private protected SerializationDelegate<StreamElement> SerializationDelegate { get; } =
        new(new StreamElementSerializer<string>(StringSerializer.Instance))
        {
            Instance = new StreamRecord<string>("value"),
        };

    private protected void AssertSelectedChannel(int expectedChannel) =>
        Assert.Equal(expectedChannel, StreamPartitioner.SelectChannel(SerializationDelegate));

    private protected void AssertSelectedChannelWithSetup(int expectedChannel, int numberOfChannels)
    {
        StreamPartitioner.Setup(numberOfChannels);
        AssertSelectedChannel(expectedChannel);
    }

    [Fact]
    public void TestSerializable()
    {
        StreamPartitioner clone = InstantiationUtil.Clone(StreamPartitioner);
        Assert.NotSame(StreamPartitioner, clone);
        Assert.Equal(StreamPartitioner, clone);
        Assert.Equal(StreamPartitioner.GetHashCode(), clone.GetHashCode());

        // not in Java
        clone.Setup(5);
        Assert.NotEqual(StreamPartitioner, clone);
        Assert.False(StreamPartitioner.Equals(null));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestProperties()
    {
        Assert.Equal(name, StreamPartitioner.ToString());
        Assert.Equal(name == "BROADCAST", StreamPartitioner.IsBroadcast);
        Assert.Equal(isPointwise, StreamPartitioner.IsPointwise);
        Assert.Equal(upstreamMapper, StreamPartitioner.UpstreamSubtaskStateMapper);
        Assert.Equal(downstreamMapper, StreamPartitioner.DownstreamSubtaskStateMapper);

        Assert.Equal(!isPointwise && name != "BROADCAST", StreamPartitioner.IsSupportsUnalignedCheckpoint);
        StreamPartitioner.DisableUnalignedCheckpoints();
        Assert.False(StreamPartitioner.IsSupportsUnalignedCheckpoint);

        StreamPartitioner copy = StreamPartitioner.Copy();
        Assert.Equal(StreamPartitioner, copy);
    }
}

/// <summary>Tests for <see cref="GlobalPartitioner"/>.</summary>
public class GlobalPartitionerTest()
    : StreamPartitionerTest(
        new GlobalPartitioner(), "GLOBAL", SubtaskStateMapper.Arbitrary, SubtaskStateMapper.First)
{
    [Fact]
    public void TestSelectChannels()
    {
        AssertSelectedChannelWithSetup(0, 1);
        AssertSelectedChannelWithSetup(0, 2);
        AssertSelectedChannelWithSetup(0, 1024);
    }
}

/// <summary>Tests for <see cref="ForwardPartitioner"/>.</summary>
public class ForwardPartitionerTest()
    : StreamPartitionerTest(
        new ForwardPartitioner(),
        "FORWARD",
        SubtaskStateMapper.Unsupported,
        SubtaskStateMapper.Unsupported,
        isPointwise: true)
{
    [Fact]
    public void TestSelectChannelsInterval()
    {
        AssertSelectedChannelWithSetup(0, 1);
        AssertSelectedChannelWithSetup(0, 2);
        AssertSelectedChannelWithSetup(0, 1024);
    }

    /// <summary>These partitioners have to be replaced before the job runs. Not in Java.</summary>
    [Fact]
    public void TestIntermediatePartitioners()
    {
        var hashPartitioner = new RebalancePartitioner();
        var forHash = new ForwardForConsecutiveHashPartitioner(hashPartitioner);
        StreamPartitioner[] partitioners = [new ForwardForUnspecifiedPartitioner(), forHash];

        foreach (StreamPartitioner partitioner in partitioners)
        {
            Assert.True(partitioner.IsPointwise);
            Assert.Throws<FlinkRuntimeException>(partitioner.Copy);
            Assert.Throws<FlinkRuntimeException>(() => partitioner.DownstreamSubtaskStateMapper);
            Assert.Throws<FlinkRuntimeException>(() => partitioner.SelectChannel(SerializationDelegate));
        }

        Assert.Same(hashPartitioner, forHash.HashPartitioner);
        forHash.DisableUnalignedCheckpoints();
        Assert.False(hashPartitioner.IsSupportsUnalignedCheckpoint);
    }
}

/// <summary>Tests for <see cref="BroadcastPartitioner"/>.</summary>
public class BroadcastPartitionerTest()
    : StreamPartitionerTest(
        new BroadcastPartitioner(),
        "BROADCAST",
        SubtaskStateMapper.Unsupported,
        SubtaskStateMapper.Unsupported)
{
    [Fact]
    public void TestSelectChannels() =>
        Assert.Throws<NotSupportedException>(() => StreamPartitioner.SelectChannel(SerializationDelegate));
}

/// <summary>Tests for <see cref="ShufflePartitioner"/>.</summary>
public class ShufflePartitionerTest()
    : StreamPartitionerTest(
        new ShufflePartitioner(), "SHUFFLE", SubtaskStateMapper.Arbitrary, SubtaskStateMapper.RoundRobin)
{
    [Fact]
    public void TestSelectChannelsInterval()
    {
        AssertSelectedChannelWithSetup(0, 1);

        StreamPartitioner.Setup(2);
        Assert.InRange(StreamPartitioner.SelectChannel(SerializationDelegate), 0, 1);

        StreamPartitioner.Setup(1024);
        Assert.InRange(StreamPartitioner.SelectChannel(SerializationDelegate), 0, 1023);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestAllChannelsAreSelected()
    {
        StreamPartitioner.Setup(3);

        int[] counts = new int[3];
        for (int i = 0; i < 3000; i++)
        {
            counts[StreamPartitioner.SelectChannel(SerializationDelegate)]++;
        }

        Assert.All(counts, count => Assert.InRange(count, 800, 1200));
    }
}

/// <summary>Tests for <see cref="RebalancePartitioner"/>.</summary>
public class RebalancePartitionerTest()
    : StreamPartitionerTest(
        new RebalancePartitioner(), "REBALANCE", SubtaskStateMapper.Arbitrary, SubtaskStateMapper.RoundRobin)
{
    [Fact]
    public void TestSelectChannelsInterval()
    {
        const int numberOfChannels = 3;
        StreamPartitioner.Setup(numberOfChannels);

        int initialChannel = StreamPartitioner.SelectChannel(SerializationDelegate);
        Assert.InRange(initialChannel, 0, numberOfChannels - 1);

        for (int i = 1; i <= 3; i++)
        {
            AssertSelectedChannel((initialChannel + i) % numberOfChannels);
        }
    }

    /// <summary>Not in Java: the instances of a step don't all start with the same channel.</summary>
    [Fact]
    public void TestStartsWithRandomChannel()
    {
        var initialChannels = new HashSet<int>();
        for (int i = 0; i < 200; i++)
        {
            var partitioner = new RebalancePartitioner();
            partitioner.Setup(3);
            initialChannels.Add(partitioner.SelectChannel(SerializationDelegate));
        }
        Assert.Equal(3, initialChannels.Count);
    }
}

/// <summary>Tests for <see cref="RescalePartitioner"/>. Java's <c>testExecutionGraphGeneration</c> follows
/// with the execution graph.</summary>
public class RescalePartitionerTest()
    : StreamPartitionerTest(
        new RescalePartitioner(),
        "RESCALE",
        SubtaskStateMapper.Unsupported,
        SubtaskStateMapper.Unsupported,
        isPointwise: true)
{
    [Fact]
    public void TestSelectChannelsInterval()
    {
        StreamPartitioner.Setup(3);
        AssertSelectedChannel(0);
        AssertSelectedChannel(1);
        AssertSelectedChannel(2);
        AssertSelectedChannel(0);
    }
}
