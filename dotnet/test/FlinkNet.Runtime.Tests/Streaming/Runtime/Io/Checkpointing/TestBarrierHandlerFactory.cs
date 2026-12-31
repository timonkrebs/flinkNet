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

using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>A factory for creating instances of <see cref="SingleCheckpointBarrierHandler"/> for
/// tests.</summary>
/// <param name="target">The task that saves its state.</param>
public sealed class TestBarrierHandlerFactory(ICheckpointableTask target)
{
    public BarrierAlignmentUtil.DelayableTimer ActionRegistration { get; init; } = (_, _) => () => { };

    public Clock Clock { get; init; } = SystemClock.Instance;

    public bool EnableCheckpointsAfterTasksFinish { get; init; } = true;

    public SingleCheckpointBarrierHandler Create(
        SingleInputGate inputGate, IChannelStateWriter? stateWriter = null) =>
        SingleCheckpointBarrierHandler.Alternating(
            "test",
            target,
            new TestSubtaskCheckpointCoordinator(stateWriter ?? new RecordingChannelStateWriter()),
            Clock,
            inputGate.NumberOfInputChannels,
            ActionRegistration,
            EnableCheckpointsAfterTasksFinish,
            inputGate);
}
