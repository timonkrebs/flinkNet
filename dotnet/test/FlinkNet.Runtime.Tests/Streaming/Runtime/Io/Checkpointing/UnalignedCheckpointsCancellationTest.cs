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
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>Unaligned checkpoints cancellation test.</summary>
public class UnalignedCheckpointsCancellationTest
{
    /// <param name="expectTriggerCheckpoint">Whether a checkpoint must be triggered.</param>
    /// <param name="expectAbortCheckpoint">Whether a checkpoint must be aborted.</param>
    /// <param name="numChannels">The number of channels; all events come from the first one.</param>
    /// <param name="events">The ids of the checkpoints: positive for a barrier, negative for a
    /// cancellation.</param>
    [Theory]
    [InlineData(false, true, 1, -10, -20)]
    [InlineData(false, true, 1, -20, -10)]
    [InlineData(false, true, 1, -10, 10)]
    [InlineData(true, true, 1, -10, 20)]
    [InlineData(false, true, 1, -20, 10)]
    [InlineData(true, false, 1, 10, 10)]
    [InlineData(true, false, 1, 10, 20)]
    [InlineData(true, true, 2, 10, 20)]
    [InlineData(true, false, 1, 20, 10)]
    [InlineData(true, false, 1, 10, -10)]
    [InlineData(true, true, 2, 10, -10)]
    [InlineData(true, true, 1, 10, -20)]
    [InlineData(true, false, 1, 20, -10)]
    public void Test(
        bool expectTriggerCheckpoint, bool expectAbortCheckpoint, int numChannels, params int[] events)
    {
        var target = new ValidatingCheckpointHandler();
        SingleInputGate inputGate = new SingleInputGateBuilder { NumberOfChannels = numChannels }.Build();
        TestInputChannel.CreateInputChannels(inputGate, numChannels);
        SingleCheckpointBarrierHandler unaligner =
            SingleCheckpointBarrierHandler.CreateUnalignedCheckpointBarrierHandler(
                TestSubtaskCheckpointCoordinator.Instance,
                "test",
                target,
                SystemClock.Instance,
                enableCheckpointsAfterTasksFinish: true,
                inputGate);

        foreach (int checkpointId in events)
        {
            target.NextExpectedCheckpointId = -1;
            if (checkpointId < 0)
            {
                unaligner.ProcessCancellationBarrier(
                    new CancelCheckpointMarker(-checkpointId), new InputChannelInfo(0, 0));
            }
            else
            {
                unaligner.ProcessBarrier(
                    new CheckpointBarrier(
                        checkpointId,
                        1,
                        CheckpointOptions.ForCheckpointWithDefaultLocation().ToUnaligned()),
                    new InputChannelInfo(0, 0),
                    isRpcTriggered: false);
            }
        }

        Assert.Equal(expectAbortCheckpoint, target.AbortedCheckpointCounter > 0);
        Assert.Equal(expectTriggerCheckpoint, target.TriggeredCheckpointCounter > 0);
    }
}
