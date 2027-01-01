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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Partitioner;

/// <summary>Tests for <see cref="CustomPartitionerWrapper{TKey, T}"/>. Not in Java.</summary>
public class CustomPartitionerWrapperTest
{
    private readonly CustomPartitionerWrapper<int, string> _partitioner = new(
        new Offset(1), new TestKeySelector<string, int>(value => value.Length));

    [Fact]
    public void TestSelectChannel()
    {
        _partitioner.Setup(3);

        Assert.Equal(1, _partitioner.SelectChannel(Record("")));
        Assert.Equal(0, _partitioner.SelectChannel(Record("ab")));
        Assert.Equal(1, _partitioner.SelectChannel(Record("abc")));
    }

    [Fact]
    public void TestProperties()
    {
        Assert.Equal("CUSTOM", _partitioner.ToString());
        Assert.False(_partitioner.IsPointwise);
        Assert.False(_partitioner.IsBroadcast);
        Assert.False(_partitioner.IsSupportsUnalignedCheckpoint);
        Assert.Equal(SubtaskStateMapper.Full, _partitioner.DownstreamSubtaskStateMapper);
    }

    /// <summary>A partitioner can have state, so every output needs its own one.</summary>
    [Fact]
    public void TestCopy()
    {
        var offset = new Offset(1);
        var partitioner = new CustomPartitionerWrapper<int, string>(
            offset, new TestKeySelector<string, int>(value => value.Length));

        StreamPartitioner copy = partitioner.Copy();
        partitioner.Setup(3);
        copy.Setup(3);
        offset.Value = 2;

        Assert.Equal(2, partitioner.SelectChannel(Record("")));
        Assert.Equal(1, copy.SelectChannel(Record("")));
        Assert.False(copy.IsSupportsUnalignedCheckpoint);
        Assert.NotEqual(partitioner, copy);
    }

    [Fact]
    public void TestKeySelectorFails()
    {
        var partitioner = new CustomPartitionerWrapper<int, string>(
            new Offset(0), new TestKeySelector<string, int>(int.Parse));
        partitioner.Setup(2);

        var exception = Assert.Throws<FlinkRuntimeException>(() => partitioner.SelectChannel(Record("abc")));
        Assert.Equal("Could not extract key from abc", exception.Message);
        Assert.IsType<FormatException>(exception.InnerException);
    }

    private static SerializationDelegate<StreamElement> Record(string value) =>
        new(new StreamElementSerializer<string>(StringSerializer.Instance))
        {
            Instance = new StreamRecord<string>(value),
        };

    private sealed class Offset(int value) : IPartitioner<int>
    {
        public int Value { get; set; } = value;

        public int Partition(int key, int numPartitions) => (key + Value) % numPartitions;
    }
}
