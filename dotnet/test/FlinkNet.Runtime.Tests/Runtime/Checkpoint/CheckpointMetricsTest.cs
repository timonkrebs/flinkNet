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
using Xunit;

namespace FlinkNet.Tests.Runtime.Checkpoint;

/// <summary>Tests for the <see cref="CheckpointMetrics"/> class.</summary>
public class CheckpointMetricsTest
{
    [Fact]
    public void TestUnalignedCheckpointType()
    {
        CheckpointMetricsBuilder metricsBuilder = new CheckpointMetricsBuilder()
            .SetBytesProcessedDuringAlignment(0L)
            .SetAlignmentDurationNanos(0L)
            .SetBytesPersistedOfThisCheckpoint(0L)
            .SetTotalBytesPersisted(0L);

        // The checkpoint shouldn't be unaligned checkpoint when builder doesn't set
        // bytesPersistedDuringAlignment
        Assert.False(metricsBuilder.Build().UnalignedCheckpoint);
        Assert.False(metricsBuilder.BuildIncomplete().UnalignedCheckpoint);

        foreach (long bytesPersistedDuringAlignment in new[] { 0L, 1L, 5L, 10L, 100L })
        {
            metricsBuilder.SetBytesPersistedDuringAlignment(bytesPersistedDuringAlignment);
            Assert.Equal(bytesPersistedDuringAlignment > 0, metricsBuilder.Build().UnalignedCheckpoint);
            Assert.Equal(
                bytesPersistedDuringAlignment > 0, metricsBuilder.BuildIncomplete().UnalignedCheckpoint);
        }
    }

    // Not in Java.
    [Fact]
    public void TestBuildAllMetrics()
    {
        CheckpointMetrics metrics = new CheckpointMetricsBuilder()
            .SetBytesProcessedDuringAlignment(1)
            .SetBytesPersistedDuringAlignment(2)
            .SetAlignmentDurationNanos(3)
            .SetSyncDurationMillis(4)
            .SetAsyncDurationMillis(5)
            .SetCheckpointStartDelayNanos(6)
            .SetBytesPersistedOfThisCheckpoint(7)
            .SetTotalBytesPersisted(8)
            .Build();

        Assert.Equal(new CheckpointMetrics(1, 2, 3, 4, 5, 6, unalignedCheckpoint: true, 7, 8), metrics);
        Assert.Equal(1, metrics.BytesProcessedDuringAlignment);
        Assert.Equal(2, metrics.BytesPersistedDuringAlignment);
        Assert.Equal(3, metrics.AlignmentDurationNanos);
        Assert.Equal(4, metrics.SyncDurationMillis);
        Assert.Equal(5, metrics.AsyncDurationMillis);
        Assert.Equal(6, metrics.CheckpointStartDelayNanos);
        Assert.True(metrics.UnalignedCheckpoint);
        Assert.Equal(7, metrics.BytesPersistedOfThisCheckpoint);
        Assert.Equal(8, metrics.TotalBytesPersisted);
        Assert.Equal(
            "CheckpointMetrics{bytesProcessedDuringAlignment=1, bytesPersistedDuringAlignment=2, "
                + "alignmentDurationNanos=3, syncDurationMillis=4, asyncDurationMillis=5, "
                + "checkpointStartDelayNanos=6, unalignedCheckpoint=true, "
                + "bytesPersistedOfThisCheckpoint=7, totalBytesPersisted=8}",
            metrics.ToString());
    }

    // Not in Java.
    [Fact]
    public void TestBuildBeforeAlignmentIsOver()
    {
        var alignmentDuration = new TaskCompletionSource<long>();
        CheckpointMetricsBuilder metricsBuilder = new CheckpointMetricsBuilder()
            .SetAlignmentDurationNanos(alignmentDuration.Task)
            .SetBytesPersistedOfThisCheckpoint(1)
            .SetTotalBytesPersisted(1);

        Assert.Throws<InvalidOperationException>(metricsBuilder.Build);
        Assert.Equal(CheckpointMetrics.Unset, metricsBuilder.GetAlignmentDurationNanosOrDefault());
        Assert.Equal(
            new CheckpointMetrics(-1, -1, -1, -1, -1, -1, unalignedCheckpoint: false, 1, 1),
            metricsBuilder.BuildIncomplete());

        metricsBuilder.SetBytesProcessedDuringAlignment(5);
        Assert.Throws<InvalidOperationException>(metricsBuilder.Build);

        alignmentDuration.SetResult(6);
        Assert.Equal(6, metricsBuilder.GetAlignmentDurationNanosOrDefault());
        Assert.Equal(
            new CheckpointMetrics(5, -1, 6, -1, -1, -1, unalignedCheckpoint: false, 1, 1),
            metricsBuilder.Build());

        Assert.Throws<InvalidOperationException>(() => metricsBuilder.SetBytesProcessedDuringAlignment(7));
        Assert.Throws<InvalidOperationException>(() => metricsBuilder.SetAlignmentDurationNanos(7));
    }

    // Not in Java.
    [Fact]
    public void TestRejectsInvalidMetrics()
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new CheckpointMetrics(-2, 0, 0, 0, 0, 0, unalignedCheckpoint: false, 0, 0));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new CheckpointMetrics(0, -2, 0, 0, 0, 0, unalignedCheckpoint: false, 0, 0));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new CheckpointMetrics(0, 0, -2, 0, 0, 0, unalignedCheckpoint: false, 0, 0));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new CheckpointMetrics(0, 0, 0, -2, 0, 0, unalignedCheckpoint: false, 0, 0));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new CheckpointMetrics(0, 0, 0, 0, -2, 0, unalignedCheckpoint: false, 0, 0));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new CheckpointMetrics(0, 0, 0, 0, 0, -2, unalignedCheckpoint: false, 0, 0));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new CheckpointMetrics(0, 0, 0, 0, 0, 0, unalignedCheckpoint: false, -1, 0));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new CheckpointMetrics(0, 0, 0, 0, 0, 0, unalignedCheckpoint: false, 0, -1));
    }
}
