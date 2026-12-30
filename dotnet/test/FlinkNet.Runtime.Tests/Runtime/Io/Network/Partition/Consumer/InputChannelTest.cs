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

using FlinkNet.Metrics;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>Tests for <see cref="InputChannel"/>.</summary>
public class InputChannelTest
{
    /// <summary>The backoff starts with the initial value, then doubles, and is capped at the
    /// maximum.</summary>
    [Theory]
    [InlineData(500, 4000, new[] { 500, 1000, 2000, 4000 })]
    [InlineData(500, 3000, new[] { 500, 1000, 2000, 3000 })]
    [InlineData(500, 500, new[] { 500 })]
    [InlineData(0, 0, new int[0])]
    // not in Java, where the last one overflows
    [InlineData(0, 100, new int[0])]
    [InlineData(1 << 30, int.MaxValue, new[] { 1 << 30, int.MaxValue })]
    public void TestExponentialBackoff(int initialBackoff, int maxBackoff, int[] expected)
    {
        InputChannel ch = CreateInputChannel(initialBackoff, maxBackoff);

        Assert.Equal(0, ch.CurrentBackoff);
        foreach (int backoff in expected)
        {
            Assert.True(ch.IncreaseBackoff());
            Assert.Equal(backoff, ch.CurrentBackoff);
        }

        Assert.False(ch.IncreaseBackoff());
        Assert.Equal(expected.LastOrDefault(), ch.CurrentBackoff);
    }

    [Fact]
    public void TestInvalidBackoff()
    {
        Assert.Throws<ArgumentException>(() => CreateInputChannel(-1, 0));
        Assert.Throws<ArgumentException>(() => CreateInputChannel(2, 1));
    }

    [Fact]
    public void TestHasError()
    {
        InputChannel ch = CreateInputChannel(0, 0);

        Assert.False(ch.HasError);
        ch.CheckError();

        ch.SetError(new InvalidOperationException("test error"));

        Assert.True(ch.HasError);
    }

    /// <summary>Not in Java: the channel only keeps the first error, and throws it as it is or as the cause
    /// of an <see cref="IOException"/>.</summary>
    [Fact]
    public void TestCheckError()
    {
        var error = new InvalidOperationException("test error");
        InputChannel ch = CreateInputChannel(0, 0);
        ch.SetError(error);
        ch.SetError(new IOException("another error"));
        IOException exception = Assert.Throws<IOException>(ch.CheckError);
        Assert.Same(error, exception.InnerException);
        Assert.Equal("test error", exception.Message);

        foreach (Exception unchanged in new Exception[]
                 {
                     new CancelTaskException("canceled"),
                     new PartitionNotFoundException(new ResultPartitionID()),
                     new IOException(),
                 })
        {
            ch = CreateInputChannel(0, 0);
            ch.SetError(unchanged);
            Assert.Same(unchanged, Assert.ThrowsAny<Exception>(ch.CheckError));
        }
    }

    private static MockInputChannel CreateInputChannel(int initialBackoff, int maxBackoff)
    {
        SingleInputGate inputGate = new SingleInputGateBuilder().Build();
        var channel = new MockInputChannel(inputGate, initialBackoff, maxBackoff);
        inputGate.SetInputChannels(channel);
        return channel;
    }

    private sealed class MockInputChannel(SingleInputGate inputGate, int initialBackoff, int maxBackoff)
        : InputChannel(
            inputGate,
            channelIndex: 0,
            new ResultPartitionID(),
            new ResultSubpartitionIndexSet(0),
            initialBackoff,
            maxBackoff,
            new SimpleCounter(),
            new SimpleCounter())
    {
        internal override bool IsReleased => false;

        public override void ResumeConsumption()
        {
        }

        public override void AcknowledgeAllRecordsProcessed()
        {
        }

        internal override void RequestSubpartitions()
        {
        }

        protected override int PeekNextBufferSubpartitionIdInternal() => throw new NotSupportedException();

        public override BufferAndAvailability? GetNextBuffer() => null;

        internal override void SendTaskEvent(TaskEvent @event)
        {
        }

        internal override void ReleaseAllResources()
        {
        }

        internal override void AnnounceBufferSize(int newBufferSize)
        {
        }

        internal override int GetBuffersInUseCount() => 0;
    }
}
