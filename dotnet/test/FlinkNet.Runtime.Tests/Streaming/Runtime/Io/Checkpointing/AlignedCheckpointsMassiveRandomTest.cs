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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>The test generates two random streams (input channels) which independently and randomly generate
/// checkpoint barriers. The two streams are very unaligned, putting heavy work on the
/// BarrierBuffer.</summary>
public class AlignedCheckpointsMassiveRandomTest
{
    private const int PageSize = 1024;

    [Fact]
    public void TestWithTwoChannelsAndRandomBarriers()
    {
        const int expectedEvery = 10_000;
        var networkBufferPool = new NetworkBufferPool(200, PageSize);
        try
        {
            var random = new Random(4711);
            int count = 0;
            var gate = new RandomGeneratingInputGate(
                [networkBufferPool.CreateBufferPool(100, 100), networkBufferPool.CreateBufferPool(100, 100)],
                [() => count++ % expectedEvery == 0, () => random.Next(expectedEvery) == 0]);

            var target = new ValidatingCheckpointHandler();
            using var checkpointedInputGate = new CheckpointedInputGate(
                gate,
                SingleCheckpointBarrierHandler.Aligned(
                    "Testing: No task associated",
                    target,
                    SystemClock.Instance,
                    gate.NumberOfInputChannels,
                    (_, _) => () => { },
                    enableCheckpointAfterTasksFinished: true,
                    gate),
                new SyncMailboxExecutor());

            for (int i = 0; i < 200_000; i++)
            {
                checkpointedInputGate.PollNext()!.Buffer?.RecycleBuffer();
            }

            Assert.Equal(
                Enumerable.Range(1, target.TriggeredCheckpointCounter).Select(id => (long)id),
                target.TriggeredCheckpoints);
            Assert.True(target.TriggeredCheckpointCounter > 1);
            Assert.Empty(target.AbortedCheckpoints);
        }
        finally
        {
            networkBufferPool.DestroyAllBufferPools();
            networkBufferPool.Destroy();
        }
    }

    private sealed class RandomGeneratingInputGate : MockIndexedInputGate
    {
        private readonly IBufferPool[] _bufferPools;
        private readonly Func<bool>[] _isNextBarrier;
        private readonly int[] _currentBarriers;
        private readonly bool[] _channelBlocked;

        private int _currentChannel;

        public RandomGeneratingInputGate(IBufferPool[] bufferPools, Func<bool>[] isNextBarrier)
            : base(gateIndex: 0, bufferPools.Length)
        {
            _bufferPools = bufferPools;
            _isNextBarrier = isNextBarrier;
            _currentBarriers = new int[bufferPools.Length];
            _channelBlocked = new bool[bufferPools.Length];
            AvailabilityHelper.ResetAvailable();
        }

        public override void CheckpointStopped(long cancelledCheckpointId)
        {
        }

        public override BufferOrEvent? GetNext()
        {
            while (true)
            {
                _currentChannel = (_currentChannel + 1) % NumberOfInputChannels;
                if (_channelBlocked[_currentChannel])
                {
                    continue;
                }

                var channelInfo = new InputChannelInfo(0, _currentChannel);
                if (_isNextBarrier[_currentChannel]())
                {
                    _channelBlocked[_currentChannel] = true;
                    if (_channelBlocked.All(blocked => blocked))
                    {
                        Array.Clear(_channelBlocked);
                    }

                    return new BufferOrEvent(
                        new CheckpointBarrier(
                            ++_currentBarriers[_currentChannel],
                            SystemClock.Instance.AbsoluteTimeMillis(),
                            CheckpointOptions.ForCheckpointWithDefaultLocation()),
                        channelInfo);
                }

                // If we exhausted the pool of a channel that is supposed to be blocked by the credit-based
                // flow control, we should poll from the second channel.
                if (_bufferPools[_currentChannel].RequestBuffer() is { } buffer)
                {
                    return new BufferOrEvent(buffer, channelInfo);
                }
            }
        }
    }
}
