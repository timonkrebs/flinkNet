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

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>
/// A builder for <see cref="CheckpointMetrics"/>.
///
/// <para>This class is not thread safe, but parts of it can actually be used from different threads.</para>
/// </summary>
public class CheckpointMetricsBuilder
{
    private Task<long> _bytesProcessedDuringAlignment = new TaskCompletionSource<long>().Task;

    private Task<long> _alignmentDurationNanos = new TaskCompletionSource<long>().Task;

    private long _bytesPersistedDuringAlignment = CheckpointMetrics.Unset;

    private long _totalBytesPersisted = CheckpointMetrics.Unset;

    public long SyncDurationMillis { get; private set; } = CheckpointMetrics.Unset;

    public long AsyncDurationMillis { get; private set; } = CheckpointMetrics.Unset;

    public long CheckpointStartDelayNanos { get; private set; } = CheckpointMetrics.Unset;

    public long BytesPersistedOfThisCheckpoint { get; private set; } = CheckpointMetrics.Unset;

    public CheckpointMetricsBuilder SetBytesProcessedDuringAlignment(long bytesProcessedDuringAlignment)
    {
        CheckNotCompleted(_bytesProcessedDuringAlignment, "bytesProcessedDuringAlignment");
        _bytesProcessedDuringAlignment = Task.FromResult(bytesProcessedDuringAlignment);
        return this;
    }

    /// <param name="bytesProcessedDuringAlignment">The number, as soon as the alignment is over.</param>
    /// <returns>This builder.</returns>
    public CheckpointMetricsBuilder SetBytesProcessedDuringAlignment(Task<long> bytesProcessedDuringAlignment)
    {
        _bytesProcessedDuringAlignment = bytesProcessedDuringAlignment;
        return this;
    }

    public Task<long> GetBytesProcessedDuringAlignment() => _bytesProcessedDuringAlignment;

    public CheckpointMetricsBuilder SetBytesPersistedDuringAlignment(long bytesPersistedDuringAlignment)
    {
        _bytesPersistedDuringAlignment = bytesPersistedDuringAlignment;
        return this;
    }

    public long GetAlignmentDurationNanosOrDefault() => GetNow(_alignmentDurationNanos);

    public CheckpointMetricsBuilder SetAlignmentDurationNanos(long alignmentDurationNanos) =>
        SetAlignmentDurationNanos(Task.FromResult(alignmentDurationNanos));

    /// <param name="alignmentDurationNanos">The duration, as soon as the alignment is over.</param>
    /// <returns>This builder.</returns>
    public CheckpointMetricsBuilder SetAlignmentDurationNanos(Task<long> alignmentDurationNanos)
    {
        CheckNotCompleted(_alignmentDurationNanos, "alignmentDurationNanos");
        _alignmentDurationNanos = alignmentDurationNanos;
        return this;
    }

    public Task<long> GetAlignmentDurationNanos() => _alignmentDurationNanos;

    public CheckpointMetricsBuilder SetSyncDurationMillis(long syncDurationMillis)
    {
        SyncDurationMillis = syncDurationMillis;
        return this;
    }

    public CheckpointMetricsBuilder SetAsyncDurationMillis(long asyncDurationMillis)
    {
        AsyncDurationMillis = asyncDurationMillis;
        return this;
    }

    public CheckpointMetricsBuilder SetCheckpointStartDelayNanos(long checkpointStartDelayNanos)
    {
        CheckpointStartDelayNanos = checkpointStartDelayNanos;
        return this;
    }

    public CheckpointMetricsBuilder SetTotalBytesPersisted(long totalBytesPersisted)
    {
        _totalBytesPersisted = totalBytesPersisted;
        return this;
    }

    public CheckpointMetricsBuilder SetBytesPersistedOfThisCheckpoint(long bytesPersistedOfThisCheckpoint)
    {
        BytesPersistedOfThisCheckpoint = bytesPersistedOfThisCheckpoint;
        return this;
    }

    /// <exception cref="InvalidOperationException">If the alignment is not over.</exception>
    public CheckpointMetrics Build() =>
        Build(
            CheckStateAndGet(_bytesProcessedDuringAlignment), CheckStateAndGet(_alignmentDurationNanos));

    /// <summary>Builds the metrics, even if the alignment is not over.</summary>
    public CheckpointMetrics BuildIncomplete() =>
        Build(GetNow(_bytesProcessedDuringAlignment), GetNow(_alignmentDurationNanos));

    private CheckpointMetrics Build(long bytesProcessedDuringAlignment, long alignmentDurationNanos) =>
        new(
            bytesProcessedDuringAlignment,
            _bytesPersistedDuringAlignment,
            alignmentDurationNanos,
            SyncDurationMillis,
            AsyncDurationMillis,
            CheckpointStartDelayNanos,
            unalignedCheckpoint: _bytesPersistedDuringAlignment > 0,
            BytesPersistedOfThisCheckpoint,
            _totalBytesPersisted);

    private static long GetNow(Task<long> value) =>
        value.IsCompletedSuccessfully ? value.Result : CheckpointMetrics.Unset;

    private static long CheckStateAndGet(Task<long> value) =>
        value.IsCompletedSuccessfully
            ? value.Result
            : throw new InvalidOperationException("The alignment of the checkpoint is not over.");

    private static void CheckNotCompleted(Task<long> value, string name)
    {
        if (value.IsCompleted)
        {
            throw new InvalidOperationException($"{name} has already been completed by someone else");
        }
    }
}
