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
using FlinkNet.Annotations;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Base class that outlines the strategy for asynchronous snapshots. Implementations of this class are
/// typically instantiated with resources that have been created in the synchronous part of a snapshot. Then,
/// the implementation of <see cref="CallInternal"/> is invoked in the asynchronous part. All resources
/// created by this methods should be released by the end of the method. If the created resources are
/// <see cref="IDisposable"/> objects and can block in calls (e.g. in/output streams), they should be
/// registered with the snapshot's <see cref="CloseableRegistry"/> so that they can be closed and unblocked on
/// cancellation. After the snapshot is finished (or cancelled), the logic will then invoke
/// <see cref="CleanupProvidedResources"/>, where implementations can release resources that have been
/// provided from the synchronous part.
/// </summary>
/// <typeparam name="T">type of the result.</typeparam>
public abstract class AsyncSnapshotCallable<T>
{
    /// <summary>Message for the <see cref="OperationCanceledException"/>.</summary>
    private const string CancellationExceptionMessage = "Async snapshot was cancelled.";

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(AsyncSnapshotCallable<>));

    /// <summary>This is used to atomically claim ownership for the resource cleanup.</summary>
    private int _isResourceCleanupOwnershipTaken;

    /// <summary>Registers streams that can block in I/O during snapshot. Forwards close from
    /// taskCancelCloseableRegistry.
    /// </summary>
    protected CloseableRegistry SnapshotCloseableRegistry { get; } = new();

    /// <summary>Takes the snapshot, and cleans up.</summary>
    /// <exception cref="OperationCanceledException">If the snapshot was cancelled.</exception>
    public T Call()
    {
        long startTime = Stopwatch.GetTimestamp();
        if (TryTakeResourceCleanupOwnership())
        {
            try
            {
                T result = CallInternal();
                LogAsyncSnapshotComplete(startTime);
                return result;
            }
            catch (Exception) when (SnapshotCloseableRegistry.IsClosed)
            {
                // the snapshot was cancelled, which closes its streams
            }
            finally
            {
                CloseSnapshotIO();
                CleanupProvidedResources();
            }
        }
        throw new OperationCanceledException(CancellationExceptionMessage);
    }

    [VisibleForTesting]
    protected void Cancel()
    {
        CloseSnapshotIO();
        if (TryTakeResourceCleanupOwnership())
        {
            CleanupProvidedResources();
        }
    }

    private bool TryTakeResourceCleanupOwnership() =>
        Interlocked.Exchange(ref _isResourceCleanupOwnershipTaken, 1) == 0;

    /// <summary>Creates a future task from this and registers it with the given
    /// <see cref="CloseableRegistry"/>. The task is unregistered again once it is done.</summary>
    /// <exception cref="IOException">If the registry is already closed. The snapshot is cancelled
    /// then.</exception>
    public AsyncSnapshotTask ToAsyncSnapshotFutureTask(CloseableRegistry taskRegistry) =>
        new(this, taskRegistry);

    /// <summary>This method implements the (async) snapshot logic. Resources acquired within this method
    /// should be released at the end of the method.</summary>
    protected abstract T CallInternal();

    /// <summary>This method implements the cleanup of resources that have been passed in (from the sync
    /// part). Called after the end of <see cref="CallInternal"/>.</summary>
    protected abstract void CleanupProvidedResources();

    /// <summary>This method is invoked after completion of the snapshot and can be overridden to output a
    /// logging about the duration of the async part.</summary>
    /// <param name="startTime">The time of <see cref="Stopwatch"/> at the start.</param>
    protected virtual void LogAsyncSnapshotComplete(long startTime)
    {
    }

    private void CloseSnapshotIO()
    {
        try
        {
            SnapshotCloseableRegistry.Dispose();
        }
        catch (Exception e)
        {
            Log.LogWarning(e, "Could not properly close incremental snapshot streams.");
        }
    }

    /// <summary><see cref="FutureTask{T}"/> that wraps a <see cref="AsyncSnapshotCallable{T}"/> and connects
    /// it with cancellation and closing.</summary>
    public sealed class AsyncSnapshotTask : FutureTask<T>, IDisposable
    {
        private readonly AsyncSnapshotCallable<T> _callable;

        private readonly CloseableRegistry _taskRegistry;

        internal AsyncSnapshotTask(AsyncSnapshotCallable<T> callable, CloseableRegistry taskRegistry)
            : base(callable.Call)
        {
            _callable = callable;
            _taskRegistry = taskRegistry;
            taskRegistry.RegisterCloseable(this);
        }

        /// <inheritdoc/>
        public override bool Cancel()
        {
            bool result = base.Cancel();
            _callable.Cancel();
            return result;
        }

        /// <summary>Cancels the snapshot. The registry of the task calls this method when it is
        /// closed.</summary>
        public void Dispose() => Cancel();

        /// <inheritdoc/>
        protected override void Done() => _taskRegistry.UnregisterCloseable(this);

        /// <summary>
        /// Discards the state of a snapshot that was almost complete when it was cancelled.
        ///
        /// <para>PORT NOTE: Java keeps this state, although nobody knows its files.</para>
        /// </summary>
        /// <param name="result">The state.</param>
        private protected override void DiscardResult(T result) =>
            StateUtil.DiscardStateObjectQuietly(result as IStateObject);
    }
}
