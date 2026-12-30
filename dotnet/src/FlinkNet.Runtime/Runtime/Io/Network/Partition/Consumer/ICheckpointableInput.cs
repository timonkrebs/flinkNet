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

using FlinkNet.Annotations;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Api;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>Input, with just basic methods for blocking and resuming consumption. It can be for example an
/// <see cref="InputGate"/> or a chained source.</summary>
[Internal]
public interface ICheckpointableInput
{
    void BlockConsumption(InputChannelInfo channelInfo);

    void ResumeConsumption(InputChannelInfo channelInfo);

    IReadOnlyList<InputChannelInfo> GetChannelInfos();

    int NumberOfInputChannels { get; }

    /// <exception cref="CheckpointException">if the checkpoint cannot be started</exception>
    void CheckpointStarted(CheckpointBarrier barrier);

    void CheckpointStopped(long cancelledCheckpointId);

    int InputGateIndex { get; }

    void ConvertToPriorityEvent(int channelIndex, int sequenceNumber);
}
