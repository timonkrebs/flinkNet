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
using FlinkNet.Runtime.State;
using Xunit;
using static FlinkNet.Runtime.Checkpoint.CheckpointOptions;
using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;

namespace FlinkNet.Tests.Runtime.Checkpoint;

/// <summary>Tests for the <see cref="CheckpointOptions"/> class.</summary>
public class CheckpointOptionsTest
{
    private static readonly CheckpointStorageLocationReference Location =
        CheckpointStorageLocationReference.Default;

    private static readonly SavepointType Savepoint = SavepointType.Savepoint(SavepointFormatType.Canonical);

    [Fact]
    public void TestDefaultCheckpoint()
    {
        CheckpointOptions options = ForCheckpointWithDefaultLocation();
        Assert.Equal(CheckpointType.Checkpoint, options.CheckpointType);
        Assert.True(options.TargetLocation.IsDefaultReference);
    }

    [Fact]
    public void TestSavepointNeedsAlignment() =>
        Assert.ThrowsAny<ArgumentException>(
            () => new CheckpointOptions(Savepoint, Location, AlignmentType.Unaligned, 0));

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInvalidOptions()
    {
        Assert.Throws<ArgumentException>(
            () => new CheckpointOptions(Savepoint, Location, AlignmentType.Unaligned));
        Assert.Throws<ArgumentException>(
            () => new CheckpointOptions(CheckpointType.Checkpoint, Location, AlignmentType.Unaligned, 10));
        Assert.Throws<ArgumentException>(() => Unaligned(Savepoint, Location));
        Assert.Throws<ArgumentException>(() => AlignedWithTimeout(Savepoint, Location, 10));
        Assert.Throws<InvalidOperationException>(
            () => NotExactlyOnce(CheckpointType.Checkpoint, Location).ToUnaligned());
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestForConfig()
    {
        CheckpointType checkpoint = CheckpointType.Checkpoint;

        // exactly-once mode is off
        Assert.Equal(
            NotExactlyOnce(checkpoint, Location), ForConfig(checkpoint, Location, false, true, 10));

        // a savepoint is always aligned
        Assert.Equal(AlignedNoTimeout(Savepoint, Location), ForConfig(Savepoint, Location, true, true, 10));

        // unaligned checkpoints are off
        Assert.Equal(
            AlignedNoTimeout(checkpoint, Location), ForConfig(checkpoint, Location, true, false, 10));

        Assert.Equal(Unaligned(checkpoint, Location), ForConfig(checkpoint, Location, true, true, 0));
        Assert.Equal(
            Unaligned(checkpoint, Location),
            ForConfig(checkpoint, Location, true, true, NoAlignedCheckpointTimeOut));
        Assert.Equal(
            AlignedWithTimeout(checkpoint, Location, 10), ForConfig(checkpoint, Location, true, true, 10));
    }

    [Theory]
    [InlineData(AlignmentType.Unaligned, false)]
    [InlineData(AlignmentType.Aligned, true)]
    [InlineData(AlignmentType.ForcedAligned, true)]
    [InlineData(AlignmentType.AtLeastOnce, false)]
    public void TestCheckpointNeedsAlignment(AlignmentType alignment, bool needsAlignment) =>
        Assert.Equal(
            needsAlignment,
            new CheckpointOptions(CheckpointType.Checkpoint, Location, alignment, NoAlignedCheckpointTimeOut)
                .NeedsAlignment);

    [Fact]
    public void TestCheckpointIsTimeoutable()
    {
        AssertTimeoutable(
            AlignedWithTimeout(CheckpointType.Checkpoint, Location, 10),
            isUnaligned: false,
            isTimeoutable: true,
            timeout: 10);
        AssertTimeoutable(
            Unaligned(CheckpointType.Checkpoint, Location),
            isUnaligned: true,
            isTimeoutable: false,
            NoAlignedCheckpointTimeOut);
        AssertTimeoutable(
            AlignedWithTimeout(CheckpointType.Checkpoint, Location, 10).WithUnalignedUnsupported(),
            isUnaligned: false,
            isTimeoutable: false,
            timeout: 10);
        AssertTimeoutable(
            Unaligned(CheckpointType.Checkpoint, Location).WithUnalignedUnsupported(),
            isUnaligned: false,
            isTimeoutable: false,
            NoAlignedCheckpointTimeOut);

        // not in Java
        AssertTimeoutable(
            AlignedWithTimeout(CheckpointType.Checkpoint, Location, 0),
            isUnaligned: false,
            isTimeoutable: false,
            timeout: 0);
    }

    [Fact]
    public void TestForceAlignmentIsReversable()
    {
        AssertReversable(AlignedWithTimeout(CheckpointType.Checkpoint, Location, 10), forceHasEffect: true);
        AssertReversable(Unaligned(CheckpointType.Checkpoint, Location), forceHasEffect: true);

        AssertReversable(AlignedNoTimeout(CheckpointType.Checkpoint, Location), forceHasEffect: false);
        AssertReversable(AlignedNoTimeout(Savepoint, Location), forceHasEffect: false);
        AssertReversable(NotExactlyOnce(CheckpointType.Checkpoint, Location), forceHasEffect: false);
        AssertReversable(NotExactlyOnce(Savepoint, Location), forceHasEffect: false);
    }

    private static void AssertReversable(CheckpointOptions options, bool forceHasEffect)
    {
        // all non-forced options support unaligned mode
        Assert.Equal(options, options.WithUnalignedSupported());

        CheckpointOptions unalignedUnsupported = options.WithUnalignedUnsupported();
        Assert.Equal(!forceHasEffect, options.Equals(unalignedUnsupported));
        Assert.Equal(options, unalignedUnsupported.WithUnalignedSupported());
    }

    private static void AssertTimeoutable(
        CheckpointOptions options, bool isUnaligned, bool isTimeoutable, long timeout)
    {
        Assert.True(options.IsExactlyOnceMode);
        Assert.Equal(!isUnaligned, options.NeedsAlignment);
        Assert.Equal(isUnaligned, options.IsUnalignedCheckpoint);
        Assert.Equal(isTimeoutable, options.IsTimeoutable);
        Assert.Equal(timeout, options.AlignedCheckpointTimeout);
    }
}
