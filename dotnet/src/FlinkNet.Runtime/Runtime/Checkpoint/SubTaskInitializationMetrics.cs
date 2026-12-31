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

/// <summary>Status of the initialization.</summary>
public enum InitializationStatus
{
    Completed,
    Failed,
}

/// <summary>A collection of simple metrics, around the initialization of a subtask.</summary>
public sealed class SubTaskInitializationMetrics
{
    /// <param name="startTs">When the initialization has started, in milliseconds since 1970 (UTC).</param>
    /// <param name="endTs">When the initialization has ended.</param>
    /// <param name="durationMetrics">Further metrics, such as the time that a part has taken.</param>
    /// <param name="status">How the initialization has ended.</param>
    public SubTaskInitializationMetrics(
        long startTs,
        long endTs,
        IReadOnlyDictionary<string, long> durationMetrics,
        InitializationStatus status)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(startTs);
        ArgumentOutOfRangeException.ThrowIfLessThan(endTs, startTs);
        ArgumentNullException.ThrowIfNull(durationMetrics);
        StartTs = startTs;
        EndTs = endTs;
        DurationMetrics = durationMetrics;
        Status = status;
    }

    /// <summary>When the initialization has started, in milliseconds since 1970 (UTC).</summary>
    public long StartTs { get; }

    /// <summary>When the initialization has ended, in milliseconds since 1970 (UTC).</summary>
    public long EndTs { get; }

    /// <summary>Further metrics by their names, such as the time that a part has taken.</summary>
    public IReadOnlyDictionary<string, long> DurationMetrics { get; }

    /// <summary>How the initialization has ended.</summary>
    public InitializationStatus Status { get; }

    public override bool Equals(object? obj) =>
        obj is SubTaskInitializationMetrics that
            && StartTs == that.StartTs
            && EndTs == that.EndTs
            && Status == that.Status
            && DurationMetrics.Count == that.DurationMetrics.Count
            && DurationMetrics.All(entry =>
                that.DurationMetrics.TryGetValue(entry.Key, out long value) && value == entry.Value);

    public override int GetHashCode() =>
        HashCode.Combine(StartTs, EndTs, Status, DurationMetrics.Count);

    public override string ToString() =>
        string.Create(null, $"SubTaskInitializationMetrics{{initializationStartTs={StartTs}, ")
            + string.Create(null, $"initializationEndTs={EndTs}, ")
            + $"durationMetrics={{{string.Join(", ", DurationMetrics)}}}, status={Status}}}";
}
