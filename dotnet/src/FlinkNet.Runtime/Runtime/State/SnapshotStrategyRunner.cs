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

using System.Diagnostics;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State;

/// <summary>Any <see cref="SnapshotStrategyRunner{T, TResources}"/>.</summary>
/// <typeparam name="T">type of the snapshot result.</typeparam>
internal interface ISnapshotStrategyRunner<T>
    where T : class, IStateObject
{
    IRunnableFuture<SnapshotResult<T>> Snapshot(
        long checkpointId,
        long timestamp,
        ICheckpointStreamFactory streamFactory,
        CheckpointOptions checkpointOptions);
}

/// <summary>A class to execute a <see cref="ISnapshotStrategy{T, TResources}"/>. It can execute a strategy
/// either synchronously or asynchronously. It takes care of common logging and resource cleaning.</summary>
/// <typeparam name="T">type of the snapshot result.</typeparam>
/// <typeparam name="TResources">type of the snapshot resources.</typeparam>
/// <param name="description">Descriptive name of the snapshot strategy that will appear in the log outputs
/// and <see cref="ToString"/>.</param>
/// <param name="snapshotStrategy">The strategy to execute.</param>
/// <param name="cancelStreamRegistry">Its snapshots are cancelled when it is closed.</param>
/// <param name="executionType">Whether the snapshot is written right away.</param>
public sealed class SnapshotStrategyRunner<T, TResources>(
    string description,
    ISnapshotStrategy<T, TResources> snapshotStrategy,
    CloseableRegistry cancelStreamRegistry,
    SnapshotExecutionType executionType) : ISnapshotStrategyRunner<T>
    where T : class, IStateObject
    where TResources : ISnapshotResources
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(SnapshotStrategyRunner<,>));

    public IRunnableFuture<SnapshotResult<T>> Snapshot(
        long checkpointId,
        long timestamp,
        ICheckpointStreamFactory streamFactory,
        CheckpointOptions checkpointOptions)
    {
        long startTime = Stopwatch.GetTimestamp();
        TResources snapshotResources = snapshotStrategy.SyncPrepareResources(checkpointId);
        LogCompleted("synchronous", streamFactory, startTime);
        SnapshotResultSupplier<T> asyncSnapshot = snapshotStrategy.AsyncSnapshot(
            snapshotResources, checkpointId, timestamp, streamFactory, checkpointOptions);

        AsyncSnapshotCallable<SnapshotResult<T>>.AsyncSnapshotTask asyncSnapshotTask =
            new AsyncSnapshot(this, asyncSnapshot, snapshotResources, streamFactory)
                .ToAsyncSnapshotFutureTask(cancelStreamRegistry);
        if (executionType == SnapshotExecutionType.Synchronous)
        {
            asyncSnapshotTask.Run();
        }
        return asyncSnapshotTask;
    }

    private void LogCompleted(
        string part, ICheckpointStreamFactory checkpointOutDescription, long startTime) =>
        Log.LogDebug(
            "{Description} ({Target}, {Part} part) in thread {Thread} took {Duration} ms.",
            description,
            checkpointOutDescription,
            part,
            Thread.CurrentThread.Name ?? Environment.CurrentManagedThreadId.ToString(null as IFormatProvider),
            (long)Stopwatch.GetElapsedTime(startTime).TotalMilliseconds);

    public override string ToString() => $"SnapshotStrategy {{{description}}}";

    /// <summary>The asynchronous part.</summary>
    private sealed class AsyncSnapshot(
        SnapshotStrategyRunner<T, TResources> runner,
        SnapshotResultSupplier<T> asyncSnapshot,
        TResources snapshotResources,
        ICheckpointStreamFactory streamFactory)
        : AsyncSnapshotCallable<SnapshotResult<T>>
    {
        protected override SnapshotResult<T> CallInternal() => asyncSnapshot(SnapshotCloseableRegistry);

        protected override void CleanupProvidedResources() => snapshotResources.Release();

        protected override void LogAsyncSnapshotComplete(long startTime) =>
            runner.LogCompleted("asynchronous", streamFactory, startTime);
    }
}
