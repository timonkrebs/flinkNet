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

using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Functions;
using FlinkNet.Api.Tuples;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Partitioner;

/// <summary>Tests for <see cref="KeyGroupStreamPartitioner{T, TKey}"/>. Except for the first test, they are
/// not in Java.</summary>
public class KeyGroupStreamPartitionerTest
{
    private readonly IKeySelector<Tuple2<string, int>, string> _keySelector =
        new TestKeySelector<Tuple2<string, int>, string>(value => value.F0!);

    private readonly KeyGroupStreamPartitioner<Tuple2<string, int>, string> _keyGroupPartitioner;

    public KeyGroupStreamPartitionerTest() =>
        _keyGroupPartitioner = new KeyGroupStreamPartitioner<Tuple2<string, int>, string>(_keySelector, 1024);

    [Fact]
    public void TestSelectChannelsGrouping()
    {
        SerializationDelegate<StreamElement> record1 = Record("test", 0);
        SerializationDelegate<StreamElement> record2 = Record("test", 42);

        Assert.Equal(SelectChannels(record1, 1), SelectChannels(record2, 1));
        Assert.Equal(SelectChannels(record1, 2), SelectChannels(record2, 2));
        Assert.Equal(SelectChannels(record1, 1024), SelectChannels(record2, 1024));
    }

    /// <summary>The records of a key go to the instance that has the state of the key.</summary>
    [Fact]
    public void TestChannelHasKeyGroup()
    {
        const int parallelism = 3;
        foreach (string key in (string[])["a", "b", "c", "d", "e", "f"])
        {
            int channel = SelectChannels(Record(key, 0), parallelism);
            KeyGroupRange keyGroups =
                KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(1024, parallelism, channel);
            Assert.True(keyGroups.Contains(KeyGroupRangeAssignment.AssignToKeyGroup(key, 1024)));
        }
    }

    [Fact]
    public void TestConfigure()
    {
        ((IConfigurableStreamPartitioner)_keyGroupPartitioner).Configure(5);
        Assert.Equal(5, _keyGroupPartitioner.MaxParallelism);

        Assert.Throws<ArgumentException>(() => _keyGroupPartitioner.Configure(0));
        Assert.Throws<ArgumentException>(() => _keyGroupPartitioner.Configure((1 << 15) + 1));
        Assert.Throws<ArgumentException>(
            () => new KeyGroupStreamPartitioner<Tuple2<string, int>, string>(_keySelector, 0));
    }

    [Fact]
    public void TestProperties()
    {
        Assert.Equal("HASH", _keyGroupPartitioner.ToString());
        Assert.Equal(SubtaskStateMapper.Arbitrary, _keyGroupPartitioner.UpstreamSubtaskStateMapper);
        Assert.Equal(SubtaskStateMapper.Range, _keyGroupPartitioner.DownstreamSubtaskStateMapper);
        Assert.True(_keyGroupPartitioner.IsSupportsUnalignedCheckpoint);
        Assert.Same(_keyGroupPartitioner, _keyGroupPartitioner.Copy());

        var other = new KeyGroupStreamPartitioner<Tuple2<string, int>, string>(_keySelector, 1024);
        Assert.Equal(_keyGroupPartitioner, other);
        Assert.Equal(_keyGroupPartitioner.GetHashCode(), other.GetHashCode());
        other.Configure(128);
        Assert.NotEqual(_keyGroupPartitioner, other);
    }

    [Fact]
    public void TestKeySelectorFails()
    {
        var partitioner = new KeyGroupStreamPartitioner<Tuple2<string, int>, string>(
            new TestKeySelector<Tuple2<string, int>, string>(_ => throw new FormatException("broken")), 128);
        partitioner.Setup(2);

        var exception = Assert.Throws<FlinkRuntimeException>(
            () => partitioner.SelectChannel(Record("test", 5)));
        Assert.Equal("Could not extract key from (test,5)", exception.Message);
        Assert.IsType<FormatException>(exception.InnerException);
    }

    [Fact]
    public void TestRecordWithoutKey()
    {
        var partitioner = new KeyGroupStreamPartitioner<Tuple2<string, int>, string?>(
            new TestKeySelector<Tuple2<string, int>, string?>(_ => null), 128);
        partitioner.Setup(2);

        Assert.Throws<ArgumentNullException>(() => partitioner.SelectChannel(Record("test", 5)));
    }

    private int SelectChannels(SerializationDelegate<StreamElement> record, int numberOfChannels)
    {
        _keyGroupPartitioner.Setup(numberOfChannels);
        return _keyGroupPartitioner.SelectChannel(record);
    }

    private static SerializationDelegate<StreamElement> Record(string key, int value) =>
        new(new StreamElementSerializer<Tuple2<string, int>>(
            TypeInformation.Of<Tuple2<string, int>>().CreateSerializer(null!)))
        {
            Instance = new StreamRecord<Tuple2<string, int>>(Tuple2.Of(key, value)),
        };
}
