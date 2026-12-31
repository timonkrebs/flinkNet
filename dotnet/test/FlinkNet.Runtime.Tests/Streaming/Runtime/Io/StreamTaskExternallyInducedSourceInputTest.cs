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

using FlinkNet.Api.Connector.Source;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Streaming.Api.Operators;
using FlinkNet.Tests.Streaming.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

/// <summary>Tests for <see cref="StreamTaskExternallyInducedSourceInput{T}"/>. Not in Java.</summary>
public class StreamTaskExternallyInducedSourceInputTest
{
    /// <summary>The reader can start a checkpoint when it has no record at the moment.</summary>
    [Fact]
    public void TestReaderStartsCheckpoint()
    {
        var reader = new InducedReader { NextCheckpoint = 7 };
        using var context = new SourceOperatorTestContext { Reader = reader };
        var checkpoints = new List<long>();
        var input = new StreamTaskExternallyInducedSourceInput<int>(
            context.Open(new MockSourceSplit(1).AddRecord(5)), checkpoints.Add, 3);
        Assert.Equal(3, input.InputIndex);

        var output = new CollectingDataOutput<int>();
        Assert.Equal(DataInputStatus.MoreAvailable, input.EmitNext(output));
        Assert.Equal([5], output.Values);
        Assert.Empty(checkpoints);
        Assert.Equal(DataInputStatus.NothingAvailable, input.EmitNext(output));
        Assert.Equal([7], checkpoints);

        reader.NextCheckpoint = null;
        Assert.Equal(DataInputStatus.NothingAvailable, input.EmitNext(output));
        Assert.Equal([7], checkpoints);
    }

    [Fact]
    public void TestBlockedInputIsNotRead()
    {
        using var context = new SourceOperatorTestContext { Reader = new InducedReader() };
        var input = new StreamTaskExternallyInducedSourceInput<int>(
            context.Open(new MockSourceSplit(1).AddRecord(5)), _ => { }, 0);
        var blockFuture = new TaskCompletionSource();
        input.BlockUntil(blockFuture.Task);
        var output = new CollectingDataOutput<int>();
        Assert.Same(blockFuture.Task, input.GetAvailableFuture());
        Assert.Equal(DataInputStatus.NothingAvailable, input.EmitNext(output));
        Assert.Empty(output.Events);

        blockFuture.SetResult();
        Assert.True(input.GetAvailableFuture().IsCompleted);
        Assert.Equal(DataInputStatus.MoreAvailable, input.EmitNext(output));
        Assert.Equal([5], output.Values);
    }

    private sealed class InducedReader()
        : MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned),
            IExternallyInducedSourceReader<int, MockSourceSplit>
    {
        public long? NextCheckpoint { get; set; }

        public long? ShouldTriggerCheckpoint() => NextCheckpoint;
    }
}
