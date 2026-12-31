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
using FlinkNet.Tests.Runtime.Io.Network.Buffers;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>Creates the buffers and events that a gate gets in a test.</summary>
internal static class BufferOrEvents
{
    public static BufferOrEvent CreateBuffer(int channel, int size = 1) =>
        new(BufferBuilderTestUtils.BuildSomeBuffer(size), new InputChannelInfo(0, channel));

    /// <summary>Creates a barrier. By default, its checkpoint is aligned.</summary>
    public static BufferOrEvent CreateBarrier(
        long checkpointId, int channel, long timestamp = 1, CheckpointOptions? options = null) =>
        CreateEvent(
            new CheckpointBarrier(
                checkpointId, timestamp, options ?? CheckpointOptions.ForCheckpointWithDefaultLocation()),
            channel);

    public static BufferOrEvent CreateCancellationBarrier(long checkpointId, int channel) =>
        CreateEvent(new CancelCheckpointMarker(checkpointId), channel);

    public static BufferOrEvent CreateEndOfPartition(int channel) =>
        CreateEvent(EndOfPartitionEvent.Instance, channel);

    private static BufferOrEvent CreateEvent(FlinkNet.Runtime.Event.AbstractEvent @event, int channel) =>
        new(@event, new InputChannelInfo(0, channel));
}
