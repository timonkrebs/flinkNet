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

using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.State;
using Xunit;
using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Serialization;

/// <summary>Tests the <see cref="EventSerializer"/> functionality for serializing
/// <see cref="CheckpointBarrier"/>s.</summary>
public class CheckpointSerializationTest
{
    private static readonly CheckpointStorageLocationReference Location =
        new([15, 52, 52, 11, 0, 0, 0, 0, 255, 233, 237, 35]);

    [Fact]
    public void TestSuspendingCheckpointBarrierSerialization() =>
        TestSerialization(
            new CheckpointOptions(SavepointType.Suspend(SavepointFormatType.Canonical), Location));

    [Fact]
    public void TestSavepointBarrierSerialization() =>
        TestSerialization(
            new CheckpointOptions(SavepointType.Savepoint(SavepointFormatType.Canonical), Location));

    [Fact]
    public void TestCheckpointBarrierSerialization() =>
        TestSerialization(new CheckpointOptions(CheckpointType.Checkpoint, Location));

    [Fact]
    public void TestFullCheckpointBarrierSerialization() =>
        TestSerialization(new CheckpointOptions(CheckpointType.FullCheckpoint, Location));

    [Fact]
    public void TestCheckpointWithDefaultLocationSerialization() =>
        TestSerialization(CheckpointOptions.ForCheckpointWithDefaultLocation());

    private static void TestSerialization(CheckpointOptions options)
    {
        var barrier = new CheckpointBarrier(int.MaxValue + 123123L, int.MaxValue + 1228L, options);

        byte[] serialized = EventSerializer.ToSerializedEvent(barrier);
        Assert.Equal(barrier, EventSerializer.FromSerializedEvent(serialized));
    }
}
