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

using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api;

/// <summary>Tests for the <see cref="CheckpointBarrier"/> type.</summary>
public class CheckpointBarrierTest
{
    /// <summary>Test serialization of the checkpoint barrier. The checkpoint barrier does not support its own
    /// serialization, in order to be immutable.</summary>
    [Fact]
    public void TestSerialization()
    {
        var barrier = new CheckpointBarrier(
            int.MaxValue + 123123L,
            int.MaxValue + 1228L,
            CheckpointOptions.ForCheckpointWithDefaultLocation());

        Assert.Throws<NotSupportedException>(() => barrier.Write(new DataOutputSerializer(1024)));
        Assert.Throws<NotSupportedException>(() => barrier.Read(new DataInputDeserializer(new byte[32])));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestOtherOptions()
    {
        CheckpointStorageLocationReference location = CheckpointStorageLocationReference.Default;
        CheckpointOptions options =
            CheckpointOptions.AlignedWithTimeout(CheckpointType.Checkpoint, location, 10);
        CheckpointOptions unaligned = CheckpointOptions.Unaligned(CheckpointType.Checkpoint, location);
        var barrier = new CheckpointBarrier(1, 2, options);

        Assert.Same(barrier, barrier.WithOptions(options));
        Assert.Equal(new CheckpointBarrier(1, 2, unaligned), barrier.WithOptions(unaligned));

        CheckpointBarrier unalignedBarrier = barrier.AsUnaligned();
        Assert.Equal(new CheckpointBarrier(1, 2, unaligned), unalignedBarrier);
        Assert.Same(unalignedBarrier, unalignedBarrier.AsUnaligned());
    }
}
