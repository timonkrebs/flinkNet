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
using Xunit;
using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;

namespace FlinkNet.Tests.Runtime.Checkpoint;

/// <summary>Not in Java: tests for the <see cref="SavepointType"/>.</summary>
public class SavepointTypeTest
{
    [Fact]
    public void TestSavepoint()
    {
        SavepointType type = SavepointType.Savepoint(SavepointFormatType.Native);

        Assert.Equal("Savepoint", type.Name);
        Assert.True(type.IsSavepoint);
        Assert.False(type.IsSynchronous);
        Assert.False(type.ShouldDrain);
        Assert.False(type.ShouldAdvanceToEndOfTime);
        Assert.False(type.ShouldIgnoreEndOfInput);
        Assert.Equal(SavepointFormatType.Native, type.FormatType);
        Assert.Equal(SharingFilesStrategy.NoSharing, type.SharingFilesStrategy);
        Assert.Equal(
            "SavepointType{name='Savepoint', postCheckpointAction=None, formatType=Native}", type.ToString());
    }

    [Fact]
    public void TestTerminate()
    {
        SavepointType type = SavepointType.Terminate(SavepointFormatType.Canonical);

        Assert.Equal("Terminate Savepoint", type.Name);
        Assert.True(type.IsSynchronous);
        Assert.True(type.ShouldDrain);
        Assert.True(type.ShouldAdvanceToEndOfTime);
        Assert.False(type.ShouldIgnoreEndOfInput);
    }

    [Fact]
    public void TestSuspend()
    {
        SavepointType type = SavepointType.Suspend(SavepointFormatType.Canonical);

        Assert.Equal("Suspend Savepoint", type.Name);
        Assert.True(type.IsSynchronous);
        Assert.False(type.ShouldDrain);
        Assert.True(type.ShouldIgnoreEndOfInput);
    }

    [Fact]
    public void TestCheckpointIsNoSavepoint()
    {
        Assert.False(CheckpointType.Checkpoint.IsSavepoint);
        Assert.Equal("Checkpoint", CheckpointType.Checkpoint.Name);
        Assert.Equal(SharingFilesStrategy.ForwardBackward, CheckpointType.Checkpoint.SharingFilesStrategy);
        Assert.Equal("Full Checkpoint", CheckpointType.FullCheckpoint.Name);
        Assert.Equal(SharingFilesStrategy.Forward, CheckpointType.FullCheckpoint.SharingFilesStrategy);
    }

    /// <summary>These are failures before the tasks know of the checkpoint.</summary>
    [Fact]
    public void TestPreFlightFailures()
    {
        Assert.True(CheckpointFailureReason.PeriodicSchedulerShutdown.IsPreFlight());
        Assert.True(CheckpointFailureReason.BlockingOutputExist.IsPreFlight());
        Assert.False(CheckpointFailureReason.CheckpointAsyncException.IsPreFlight());
        Assert.False(CheckpointFailureReason.TriggerCheckpointFailure.IsPreFlight());
    }
}
