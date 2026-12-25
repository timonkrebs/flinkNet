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

using FlinkNet.Annotations;
using FlinkNet.Metrics.Groups;

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// A context class for the <see cref="ISplitEnumerator{TSplit, TCheckpoint}"/>. This class serves the
/// following purposes:
///
/// <list type="number">
///   <item><description>Host information necessary for the split enumerator to make split assignment
///   decisions.</description></item>
///   <item><description>Accept and track the split assignment from the enumerator.</description></item>
///   <item><description>Provide a managed threading model so the split enumerators do not need to create
///   their own internal threads.</description></item>
/// </list>
/// </summary>
/// <typeparam name="TSplit">The type of the splits.</typeparam>
[Public]
public interface ISplitEnumeratorContext<TSplit>
    where TSplit : ISourceSplit
{
    /// <summary>Returns the metric group of the split enumerator.</summary>
    ISplitEnumeratorMetricGroup GetMetricGroup();

    /// <summary>
    /// Send a source event to a source reader. The source reader is identified by its subtask ID.
    /// </summary>
    /// <param name="subtaskId">The subtask ID of the source reader to send this event to.</param>
    /// <param name="sourceEvent">The source event to send.</param>
    void SendEventToSourceReader(int subtaskId, ISourceEvent sourceEvent);

    /// <summary>
    /// Send a source event to a source reader. The source reader is identified by its subtask ID and attempt
    /// number. It is similar to <see cref="SendEventToSourceReader(int, ISourceEvent)"/> but it is aware of
    /// the subtask execution attempt to send this event to.
    ///
    /// <para>The split enumerator must invoke this method instead of
    /// <see cref="SendEventToSourceReader(int, ISourceEvent)"/> if it is used in cases that a subtask can
    /// have multiple concurrent execution attempts, e.g. if speculative execution is enabled. Otherwise an
    /// error will be thrown when the split enumerator tries to send a custom source event.</para>
    /// </summary>
    /// <param name="subtaskId">The subtask ID of the source reader to send this event to.</param>
    /// <param name="attemptNumber">The attempt number of the source reader to send this event to.</param>
    /// <param name="sourceEvent">The source event to send.</param>
    void SendEventToSourceReader(int subtaskId, int attemptNumber, ISourceEvent sourceEvent) =>
        throw new NotSupportedException();

    /// <summary>The current parallelism of this source. Note that due to auto-scaling, the parallelism may
    /// change over time. Therefore the split enumerator should not cache this value, but always read this
    /// property to get the latest parallelism.</summary>
    int CurrentParallelism { get; }

    /// <summary>
    /// Get the currently registered readers. The mapping is from subtask ID to the reader info.
    ///
    /// <para>Note that if a subtask has multiple concurrent attempts, the map will contain the earliest
    /// attempt of that subtask. This is for compatibility purpose. It's recommended to use
    /// <see cref="RegisteredReadersOfAttempts"/> instead.</para>
    /// </summary>
    /// <returns>The currently registered readers.</returns>
    IReadOnlyDictionary<int, ReaderInfo> RegisteredReaders();

    /// <summary>
    /// Get the currently registered readers of all the subtask attempts. The mapping is from subtask ID to a
    /// map which maps an attempt to its reader info.
    /// </summary>
    /// <returns>The currently registered readers.</returns>
    IReadOnlyDictionary<int, IReadOnlyDictionary<int, ReaderInfo>> RegisteredReadersOfAttempts() =>
        throw new NotSupportedException();

    /// <summary>
    /// Assign the splits.
    /// </summary>
    /// <param name="newSplitAssignments">The new split assignments to add.</param>
    void AssignSplits(SplitsAssignment<TSplit> newSplitAssignments);

    /// <summary>
    /// Assigns a single split.
    ///
    /// <para>When assigning multiple splits, it is more efficient to assign all of them in a single call to
    /// the <see cref="AssignSplits"/> method.</para>
    /// </summary>
    /// <param name="split">The new split.</param>
    /// <param name="subtask">The index of the operator's parallel subtask that shall receive the
    /// split.</param>
    void AssignSplit(TSplit split, int subtask) =>
        AssignSplits(new SplitsAssignment<TSplit>(split, subtask));

    /// <summary>
    /// Signals a subtask that it will not receive any further split.
    /// </summary>
    /// <param name="subtask">The index of the operator's parallel subtask that shall be signaled it will not
    /// receive any further split.</param>
    void SignalNoMoreSplits(int subtask);

    /// <summary>
    /// Invoke the function and hand over the return value to the handler which will be executed by the source
    /// coordinator. When this method is invoked multiple times, the functions may be executed in a thread
    /// pool concurrently.
    ///
    /// <para>It is important to make sure that the function does not modify any shared state, especially the
    /// states that will be a part of the <see cref="ISplitEnumerator{TSplit, TCheckpoint}.SnapshotState"/>.
    /// Otherwise, there might be unexpected behavior.</para>
    ///
    /// <para>Note that an exception thrown from the handler would result in failing the job.</para>
    /// </summary>
    /// <param name="callable">The function to call.</param>
    /// <param name="handler">A handler that handles the return value of or the exception thrown from the
    /// function.</param>
    void CallAsync<T>(Func<T> callable, Action<T?, Exception?> handler);

    /// <summary>
    /// Invoke the given function periodically and hand over the return value to the handler which will be
    /// executed by the source coordinator. When this method is invoked multiple times, the functions may be
    /// executed in a thread pool concurrently.
    ///
    /// <para>It is important to make sure that the function does not modify any shared state, especially the
    /// states that will be a part of the <see cref="ISplitEnumerator{TSplit, TCheckpoint}.SnapshotState"/>.
    /// Otherwise, there might be unexpected behavior.</para>
    ///
    /// <para>Note that an exception thrown from the handler would result in failing the job.</para>
    /// </summary>
    /// <param name="callable">The function to call.</param>
    /// <param name="handler">A handler that handles the return value of or the exception thrown from the
    /// function.</param>
    /// <param name="initialDelayMillis">The initial delay of calling the function, in milliseconds.</param>
    /// <param name="periodMillis">The period between two invocations of the function, in
    /// milliseconds.</param>
    void CallAsync<T>(
        Func<T> callable, Action<T?, Exception?> handler, long initialDelayMillis, long periodMillis);

    /// <summary>
    /// Invoke the given action in the source coordinator thread.
    ///
    /// <para>This can be useful when the enumerator needs to execute some action (like assigning splits)
    /// triggered by some external events. E.g., the watermark from another source advanced and this source is
    /// now able to assign splits to awaiting readers. The trigger can be initiated from the coordinator
    /// thread of the other source. Instead of using a lock for thread safety, this API allows to run such an
    /// externally triggered action in the coordinator thread. Hence, we can ensure all enumerator actions are
    /// serialized in the single coordinator thread.</para>
    ///
    /// <para>It is important that the action does not block.</para>
    /// </summary>
    /// <param name="runnable">An action to execute.</param>
    void RunInCoordinatorThread(Action runnable);

    /// <summary>
    /// Reports to JM whether this source is currently processing backlog.
    ///
    /// <para>When a source is processing backlog, it means the records being emitted by this source are
    /// already stale and there is no processing latency requirement for these records. This allows downstream
    /// operators to optimize throughput instead of reducing latency for intermediate results.</para>
    ///
    /// <para>If no API has been explicitly invoked to specify the backlog status of a source, the source is
    /// considered to not process a backlog by default.</para>
    /// </summary>
    [PublicEvolving]
    void SetIsProcessingBacklog(bool isProcessingBacklog) => throw new NotSupportedException();
}
