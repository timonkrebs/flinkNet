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
using FlinkNet.Annotations;

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>A collection of simple metrics, around the triggering of a checkpoint.</summary>
public sealed record CheckpointMetrics
{
    /// <summary>The value of a metric that is unknown or not set.</summary>
    public const long Unset = -1L;

    [VisibleForTesting]
    public CheckpointMetrics()
        : this(Unset, Unset, Unset, Unset, Unset, Unset, unalignedCheckpoint: false, 0L, 0L)
    {
    }

    public CheckpointMetrics(
        long bytesProcessedDuringAlignment,
        long bytesPersistedDuringAlignment,
        long alignmentDurationNanos,
        long syncDurationMillis,
        long asyncDurationMillis,
        long checkpointStartDelayNanos,
        bool unalignedCheckpoint,
        long bytesPersistedOfThisCheckpoint,
        long totalBytesPersisted)
    {
        // these may be "-1", in case the values are unknown or not set
        ArgumentOutOfRangeException.ThrowIfLessThan(bytesProcessedDuringAlignment, Unset);
        ArgumentOutOfRangeException.ThrowIfLessThan(bytesPersistedDuringAlignment, Unset);
        ArgumentOutOfRangeException.ThrowIfLessThan(syncDurationMillis, Unset);
        ArgumentOutOfRangeException.ThrowIfLessThan(asyncDurationMillis, Unset);
        ArgumentOutOfRangeException.ThrowIfLessThan(alignmentDurationNanos, Unset);
        ArgumentOutOfRangeException.ThrowIfLessThan(checkpointStartDelayNanos, Unset);
        ArgumentOutOfRangeException.ThrowIfNegative(bytesPersistedOfThisCheckpoint);
        ArgumentOutOfRangeException.ThrowIfNegative(totalBytesPersisted);

        BytesProcessedDuringAlignment = bytesProcessedDuringAlignment;
        BytesPersistedDuringAlignment = bytesPersistedDuringAlignment;
        AlignmentDurationNanos = alignmentDurationNanos;
        SyncDurationMillis = syncDurationMillis;
        AsyncDurationMillis = asyncDurationMillis;
        CheckpointStartDelayNanos = checkpointStartDelayNanos;
        UnalignedCheckpoint = unalignedCheckpoint;
        BytesPersistedOfThisCheckpoint = bytesPersistedOfThisCheckpoint;
        TotalBytesPersisted = totalBytesPersisted;
    }

    public long BytesProcessedDuringAlignment { get; }

    public long BytesPersistedDuringAlignment { get; }

    /// <summary>The duration (in nanoseconds) that the stream alignment for the checkpoint took.</summary>
    public long AlignmentDurationNanos { get; }

    /// <summary>The duration (in milliseconds) of the synchronous part of the operator checkpoint.</summary>
    public long SyncDurationMillis { get; }

    /// <summary>The duration (in milliseconds) of the asynchronous part of the operator checkpoint.</summary>
    public long AsyncDurationMillis { get; }

    public long CheckpointStartDelayNanos { get; }

    /// <summary>Is the checkpoint completed as an unaligned checkpoint.</summary>
    public bool UnalignedCheckpoint { get; }

    public long BytesPersistedOfThisCheckpoint { get; }

    public long TotalBytesPersisted { get; }

    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"CheckpointMetrics{{bytesProcessedDuringAlignment={BytesProcessedDuringAlignment}, "
                + $"bytesPersistedDuringAlignment={BytesPersistedDuringAlignment}, "
                + $"alignmentDurationNanos={AlignmentDurationNanos}, "
                + $"syncDurationMillis={SyncDurationMillis}, "
                + $"asyncDurationMillis={AsyncDurationMillis}, "
                + $"checkpointStartDelayNanos={CheckpointStartDelayNanos}, "
                + $"unalignedCheckpoint={(UnalignedCheckpoint ? "true" : "false")}, "
                + $"bytesPersistedOfThisCheckpoint={BytesPersistedOfThisCheckpoint}, "
                + $"totalBytesPersisted={TotalBytesPersisted}}}");
}
