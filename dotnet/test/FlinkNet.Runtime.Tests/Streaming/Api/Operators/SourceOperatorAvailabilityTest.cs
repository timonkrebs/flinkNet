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
using FlinkNet.Core.Io;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Streaming.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests when a <see cref="SourceOperator{TOut,TSplit}"/> is available. Port of Java's
/// <c>SourceOperatorIdleTest</c>, with more tests.</summary>
public class SourceOperatorAvailabilityTest
{
    [Fact]
    public void TestSameAvailabilityFuture()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open(SourceOperatorTestContext.MockSplit);
        @operator.EmitNext(new CollectingDataOutput<int>());
        Task initialFuture = @operator.GetAvailableFuture();
        Assert.False(initialFuture.IsCompleted);
        Task secondFuture = @operator.GetAvailableFuture();
        Assert.NotSame(IAvailabilityProvider.Available, initialFuture);
        Assert.Same(initialFuture, secondFuture);
    }

    /// <summary>Not in Java. A future that is rarely completed must not collect more and more actions while
    /// the task waits for it again and again (FLINK-25728).</summary>
    [Fact]
    public void TestWaitingAgainNeedsNoMemory()
    {
        using var context = new SourceOperatorTestContext { Reader = new ReaderWithFuture() };
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.EmitNext(new CollectingDataOutput<int>());
        Assert.False(@operator.GetAvailableFuture().IsCompleted);
        const int numCalls = 1000;
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < numCalls; i++)
        {
            @operator.GetAvailableFuture();
        }

        Assert.InRange(GC.GetAllocatedBytesForCurrentThread() - before, 0, numCalls);
    }

    /// <summary>Not in Java, where the whole TaskManager process ends.</summary>
    [Fact]
    public void TestFutureOfReaderFailsWhileTaskWaits()
    {
        var reader = new ReaderWithFuture();
        using var context = new SourceOperatorTestContext { Reader = reader };
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        var output = new CollectingDataOutput<int>();
        Assert.Equal(DataInputStatus.NothingAvailable, @operator.EmitNext(output));
        Task availableFuture = @operator.GetAvailableFuture();
        var failure = new IOException("connection lost");
        reader.Available.SetException(failure);

        // The task wakes up. It learns about the failure when it wants to wait again.
        Assert.True(availableFuture.IsCompletedSuccessfully);
        Assert.Equal(DataInputStatus.NothingAvailable, @operator.EmitNext(output));
        Assert.Same(failure, Assert.Throws<IOException>(() => WaitForReader(@operator)));
    }

    /// <summary>Not in Java, where the task never waits again, and asks the reader all the time.</summary>
    [Fact]
    public void TestFutureOfReaderHasAlreadyFailed()
    {
        var reader = new ReaderWithFuture();
        using var context = new SourceOperatorTestContext { Reader = reader };
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.EmitNext(new CollectingDataOutput<int>());
        var failure = new IOException("connection lost");
        reader.Available.SetException(failure);

        Assert.Same(failure, Assert.Throws<IOException>(() => WaitForReader(@operator)));
        // The source can still be stopped.
        @operator.Stop(StopMode.NoDrain);
        Assert.True(@operator.GetAvailableFuture().IsCompletedSuccessfully);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestStopWhileTaskWaits()
    {
        using var context = new SourceOperatorTestContext { Reader = new ReaderWithFuture() };
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        var output = new CollectingDataOutput<int>();
        @operator.EmitNext(output);
        Task availableFuture = @operator.GetAvailableFuture();
        Assert.False(availableFuture.IsCompleted);
        @operator.Stop(StopMode.NoDrain);

        Assert.True(availableFuture.IsCompletedSuccessfully);
        Assert.Equal(DataInputStatus.Stopped, @operator.EmitNext(output));
        Assert.Equal(DataInputStatus.EndOfInput, @operator.EmitNext(output));
        Assert.Empty(output.Events);
    }

    private static void WaitForReader(SourceOperator<int> @operator) => @operator.GetAvailableFuture();

    private sealed class ReaderWithFuture : MockSourceReader
    {
        public TaskCompletionSource Available { get; set; } = new();

        public override InputStatus PollNext(IReaderOutput<int> output) => InputStatus.NothingAvailable;

        public override Task IsAvailable() => Available.Task;
    }
}
