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

using System.Globalization;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.State;

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>
/// Options for performing the checkpoint. Note that different <see cref="CheckpointBarrier">barriers</see>
/// may have different options.
///
/// <para>The <c>CheckpointProperties</c> are related and cover properties that are only relevant at the
/// <c>CheckpointCoordinator</c>. These options are relevant at the tasks running on task managers.</para>
/// </summary>
public sealed class CheckpointOptions
{
    /// <summary>How a checkpoint should be aligned.</summary>
    public enum AlignmentType
    {
        AtLeastOnce,
        Aligned,
        Unaligned,
        ForcedAligned,
    }

    public const long NoAlignedCheckpointTimeOut = long.MaxValue;

    private static readonly CheckpointOptions CheckpointAtDefaultLocation =
        new(Runtime.Checkpoint.CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default);

    public CheckpointOptions(
        ISnapshotType checkpointType,
        CheckpointStorageLocationReference targetLocation,
        AlignmentType alignmentType = AlignmentType.Aligned,
        long alignedCheckpointTimeout = NoAlignedCheckpointTimeOut)
    {
        ArgumentNullException.ThrowIfNull(checkpointType);
        ArgumentNullException.ThrowIfNull(targetLocation);
        if (alignmentType == AlignmentType.Unaligned && checkpointType.IsSavepoint)
        {
            throw new ArgumentException("Savepoint can't be unaligned");
        }
        if (alignedCheckpointTimeout != NoAlignedCheckpointTimeOut
            && alignmentType == AlignmentType.Unaligned)
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Unaligned checkpoint can't have timeout ({alignedCheckpointTimeout})"));
        }

        CheckpointType = checkpointType;
        TargetLocation = targetLocation;
        Alignment = alignmentType;
        AlignedCheckpointTimeout = alignedCheckpointTimeout;
    }

    /// <summary>The type of checkpoint to perform.</summary>
    public ISnapshotType CheckpointType { get; }

    /// <summary>The target location for the checkpoint.</summary>
    public CheckpointStorageLocationReference TargetLocation { get; }

    public AlignmentType Alignment { get; }

    /// <summary>The time in milliseconds after which an aligned checkpoint becomes unaligned.</summary>
    public long AlignedCheckpointTimeout { get; }

    public bool NeedsAlignment =>
        IsExactlyOnceMode && (CheckpointType.IsSavepoint || !IsUnalignedCheckpoint);

    public bool IsTimeoutable =>
        Alignment == AlignmentType.Aligned
            && AlignedCheckpointTimeout is > 0 and not NoAlignedCheckpointTimeOut;

    public bool IsExactlyOnceMode => Alignment != AlignmentType.AtLeastOnce;

    public bool IsUnalignedCheckpoint => Alignment == AlignmentType.Unaligned;

    public bool NeedsChannelState => IsUnalignedCheckpoint || IsTimeoutable;

    public static CheckpointOptions NotExactlyOnce(
        ISnapshotType type, CheckpointStorageLocationReference location) =>
        new(type, location, AlignmentType.AtLeastOnce);

    public static CheckpointOptions AlignedNoTimeout(
        ISnapshotType type, CheckpointStorageLocationReference location) =>
        new(type, location, AlignmentType.Aligned);

    public static CheckpointOptions Unaligned(
        ISnapshotType type, CheckpointStorageLocationReference location) =>
        new(CheckNoSavepoint(type), location, AlignmentType.Unaligned);

    public static CheckpointOptions AlignedWithTimeout(
        ISnapshotType type, CheckpointStorageLocationReference location, long alignedCheckpointTimeout) =>
        new(CheckNoSavepoint(type), location, AlignmentType.Aligned, alignedCheckpointTimeout);

    public static CheckpointOptions ForConfig(
        ISnapshotType checkpointType,
        CheckpointStorageLocationReference locationReference,
        bool isExactlyOnceMode,
        bool isUnalignedEnabled,
        long alignedCheckpointTimeout)
    {
        if (!isExactlyOnceMode)
        {
            return NotExactlyOnce(checkpointType, locationReference);
        }
        if (checkpointType.IsSavepoint || !isUnalignedEnabled)
        {
            return AlignedNoTimeout(checkpointType, locationReference);
        }
        return alignedCheckpointTimeout is 0 or NoAlignedCheckpointTimeOut
            ? Unaligned(checkpointType, locationReference)
            : AlignedWithTimeout(checkpointType, locationReference, alignedCheckpointTimeout);
    }

    public static CheckpointOptions ForCheckpointWithDefaultLocation() => CheckpointAtDefaultLocation;

    public CheckpointOptions WithUnalignedSupported()
    {
        if (Alignment == AlignmentType.ForcedAligned)
        {
            return AlignedCheckpointTimeout != NoAlignedCheckpointTimeOut
                ? AlignedWithTimeout(CheckpointType, TargetLocation, AlignedCheckpointTimeout)
                : Unaligned(CheckpointType, TargetLocation);
        }
        return this;
    }

    public CheckpointOptions WithUnalignedUnsupported() =>
        NeedsChannelState
            ? new CheckpointOptions(
                CheckNoSavepoint(CheckpointType),
                TargetLocation,
                AlignmentType.ForcedAligned,
                AlignedCheckpointTimeout)
            : this;

    public CheckpointOptions ToUnaligned() =>
        Alignment == AlignmentType.Aligned
            ? Unaligned(CheckpointType, TargetLocation)
            : throw new InvalidOperationException("Only an aligned checkpoint can become unaligned.");

    public override bool Equals(object? obj) =>
        obj is CheckpointOptions that
            && CheckpointType.Equals(that.CheckpointType)
            && TargetLocation.Equals(that.TargetLocation)
            && Alignment == that.Alignment
            && AlignedCheckpointTimeout == that.AlignedCheckpointTimeout;

    public override int GetHashCode() =>
        HashCode.Combine(TargetLocation, CheckpointType, Alignment, AlignedCheckpointTimeout);

    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"CheckpointOptions{{checkpointType={CheckpointType}, targetLocation={TargetLocation}, "
                + $"alignmentType={Alignment}, alignedCheckpointTimeout={AlignedCheckpointTimeout}}}");

    private static ISnapshotType CheckNoSavepoint(ISnapshotType type) =>
        type.IsSavepoint ? throw new ArgumentException("Savepoints can not be unaligned") : type;
}
