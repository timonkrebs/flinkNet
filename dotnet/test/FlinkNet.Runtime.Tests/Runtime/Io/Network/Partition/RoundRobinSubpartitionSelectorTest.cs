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

using FlinkNet.Runtime.Io.Network.Partition;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Not in Java: tests for the <see cref="RoundRobinSubpartitionSelector{T}"/> and its
/// <see cref="DeduplicatedQueue{T}"/>.</summary>
public class RoundRobinSubpartitionSelectorTest
{
    private readonly RoundRobinSubpartitionSelector<string> _selector = new();

    [Fact]
    public void TestOneAfterTheOther()
    {
        Assert.Null(_selector.GetNextSubpartitionToConsume());
        Assert.False(_selector.IsMoreSubpartitionSwitchable);
        Assert.True(_selector.NotifyDataAvailable("a"));
        Assert.True(_selector.NotifyDataAvailable("b"));
        Assert.False(_selector.NotifyDataAvailable("a"));

        Assert.Equal(["a", "b", "a"], Consume(3));

        // b has no more data
        Assert.Equal("b", _selector.GetNextSubpartitionToConsume());
        _selector.MarkLastConsumptionStatus(isDataAvailable: false, isPartialRecord: false);
        Assert.True(_selector.IsMoreSubpartitionSwitchable);
        Assert.Equal(["a", "a"], Consume(2));

        Assert.Equal("a", _selector.GetNextSubpartitionToConsume());
        _selector.MarkLastConsumptionStatus(isDataAvailable: false, isPartialRecord: false);
        Assert.False(_selector.IsMoreSubpartitionSwitchable);
        Assert.Null(_selector.GetNextSubpartitionToConsume());
    }

    /// <summary>A subpartition that has just been read is only read again if no other one has data, also if
    /// it was notified first.</summary>
    [Fact]
    public void TestDoesNotRepeatSubpartition()
    {
        _selector.NotifyDataAvailable("a");
        Assert.Equal(["a"], Consume(1));
        _selector.NotifyDataAvailable("b");

        Assert.Equal(["b", "a", "b"], Consume(3));
    }

    /// <summary>The rest of a record must follow before anything else.</summary>
    [Fact]
    public void TestPartialRecord()
    {
        _selector.NotifyDataAvailable("a");
        _selector.NotifyDataAvailable("b");

        Assert.Equal(["a", "a"], Consume(2, isPartialRecord: true));
        Assert.False(_selector.IsMoreSubpartitionSwitchable);

        // It has to wait for the rest.
        Assert.Equal("a", _selector.GetNextSubpartitionToConsume());
        _selector.MarkLastConsumptionStatus(isDataAvailable: false, isPartialRecord: false);
        Assert.False(_selector.IsMoreSubpartitionSwitchable);
        Assert.True(_selector.NotifyDataAvailable("a"));

        Assert.Equal(["a", "b", "a"], Consume(3));
        Assert.True(_selector.IsMoreSubpartitionSwitchable);
    }

    [Fact]
    public void TestDeduplicatedQueue()
    {
        var queue = new DeduplicatedQueue<string>();
        Assert.True(queue.IsEmpty);
        Assert.False(queue.TryPeek(out _));
        Assert.False(queue.TryPoll(out _));

        Assert.True(queue.Add("a"));
        Assert.True(queue.Add("b"));
        Assert.True(queue.Add("c"));
        Assert.False(queue.Add("a"));
        Assert.False(queue.IsEmpty);
        Assert.Equal(["a", "b", "c"], queue.Values);

        Assert.True(queue.Remove("b"));
        Assert.False(queue.Remove("b"));
        Assert.True(queue.TryPeek(out string? first));
        Assert.Equal("a", first);
        Assert.True(queue.TryPoll(out first));
        Assert.Equal("a", first);
        Assert.True(queue.Add("a"));
        Assert.Equal(["c", "a"], queue.Values);
    }

    private List<string?> Consume(int numberOfBuffers, bool isPartialRecord = false)
    {
        var subpartitions = new List<string?>();
        for (int i = 0; i < numberOfBuffers; i++)
        {
            subpartitions.Add(_selector.GetNextSubpartitionToConsume());
            _selector.MarkLastConsumptionStatus(isDataAvailable: true, isPartialRecord);
        }
        return subpartitions;
    }
}
