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
using FlinkNet.Api.Common.State;
using FlinkNet.Core.Io;
using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// The interface for a source reader which is responsible for reading the records from the source splits
/// assigned by the <see cref="ISplitEnumerator{TSplit, TCheckpoint}"/>.
///
/// <para>Implementations can provide the following metrics:</para>
///
/// <list type="bullet">
///   <item><description><see cref="IOperatorIOMetricGroup.NumRecordsInCounter"/> (highly
///   recommended)</description></item>
///   <item><description><see cref="IOperatorIOMetricGroup.NumBytesInCounter"/>
///   (recommended)</description></item>
///   <item><description><see cref="ISourceReaderMetricGroup.NumRecordsInErrorsCounter"/>
///   (recommended)</description></item>
///   <item><description><see cref="ISourceReaderMetricGroup.SetPendingRecordsGauge"/></description></item>
///   <item><description><see cref="ISourceReaderMetricGroup.SetPendingBytesGauge"/></description></item>
/// </list>
/// </summary>
/// <typeparam name="T">The type of the record emitted by this source reader.</typeparam>
/// <typeparam name="TSplit">The type of the source splits.</typeparam>
[Public]
public interface ISourceReader<T, TSplit> : IDisposable, ICheckpointListener
    where TSplit : ISourceSplit
{
    /// <summary>Start the reader.</summary>
    void Start();

    /// <summary>
    /// Poll the next available record into the <see cref="IReaderOutput{T}"/>.
    ///
    /// <para>The implementation must make sure this method is non-blocking.</para>
    ///
    /// <para>Although the implementation can emit multiple records into the given output, it is recommended
    /// not doing so. Instead, emit one record into the output and return an
    /// <see cref="InputStatus.MoreAvailable"/> to let the caller thread know there are more records
    /// available.</para>
    /// </summary>
    /// <returns>The status of the source reader after the method invocation.</returns>
    InputStatus PollNext(IReaderOutput<T> output);

    /// <summary>
    /// Checkpoint on the state of the source.
    /// </summary>
    /// <returns>The state of the source.</returns>
    IList<TSplit> SnapshotState(long checkpointId);

    /// <summary>
    /// Returns a task that signals that data is available from the reader.
    ///
    /// <para>Once the task completes, the runtime will keep calling the <see cref="PollNext"/> method until
    /// that method returns a status other than <see cref="InputStatus.MoreAvailable"/>. After that, the
    /// runtime will again call this method to obtain the next task. Once that completes, it will again call
    /// <see cref="PollNext"/> and so on.</para>
    ///
    /// <para>The contract is the following: If the reader has data available, then all tasks previously
    /// returned by this method must eventually complete. Otherwise the source might stall
    /// indefinitely.</para>
    ///
    /// <para>It is not a problem to have occasional "false positives", meaning to complete a task even if no
    /// data is available. However, one should not use an "always complete" task in cases no data is
    /// available, because that will result in busy waiting loops calling <c>PollNext(...)</c> even though no
    /// data is available.</para>
    /// </summary>
    /// <returns>A task that will be completed once there is a record available to poll.</returns>
    Task IsAvailable();

    /// <summary>
    /// Adds a list of splits for this reader to read. This method is called when the enumerator assigns a
    /// split via <see cref="ISplitEnumeratorContext{TSplit}.AssignSplit"/> or
    /// <see cref="ISplitEnumeratorContext{TSplit}.AssignSplits"/>.
    /// </summary>
    /// <param name="splits">The splits assigned by the split enumerator.</param>
    void AddSplits(IList<TSplit> splits);

    /// <summary>
    /// This method is called when the reader is notified that it will not receive any further splits.
    ///
    /// <para>It is triggered when the enumerator calls
    /// <see cref="ISplitEnumeratorContext{TSplit}.SignalNoMoreSplits"/> with the reader's parallel
    /// subtask.</para>
    /// </summary>
    void NotifyNoMoreSplits();

    /// <summary>
    /// Handle a custom source event sent by the split enumerator. This method is called when the enumerator
    /// sends an event via
    /// <see cref="ISplitEnumeratorContext{TSplit}.SendEventToSourceReader(int, ISourceEvent)"/>.
    ///
    /// <para>This method has a default implementation that does nothing, because most sources do not require
    /// any custom events.</para>
    /// </summary>
    /// <param name="sourceEvent">The event sent by the split enumerator.</param>
    void HandleSourceEvents(ISourceEvent sourceEvent)
    {
    }

    /// <summary>We have an empty default implementation here because most source readers do not have to
    /// implement the method.</summary>
    /// <seealso cref="ICheckpointListener.NotifyCheckpointComplete"/>
    void ICheckpointListener.NotifyCheckpointComplete(long checkpointId)
    {
    }

    /// <summary>
    /// Pauses or resumes reading of individual source splits.
    ///
    /// <para>Note that no other methods can be called in parallel, so updating subscriptions can be done
    /// atomically. This method is simply providing connectors with more expressive APIs the opportunity to
    /// update all subscriptions at once.</para>
    ///
    /// <para>This is currently used to align the watermarks of splits, if watermark alignment is used and the
    /// source reads from more than one split.</para>
    ///
    /// <para>The default implementation throws a <see cref="NotSupportedException"/> where the default
    /// implementation will be removed in future releases. To be compatible with future releases, it is
    /// recommended to implement this method and override the default implementation.</para>
    /// </summary>
    /// <param name="splitsToPause">The splits to pause.</param>
    /// <param name="splitsToResume">The splits to resume.</param>
    [PublicEvolving]
    void PauseOrResumeSplits(ICollection<string> splitsToPause, ICollection<string> splitsToResume) =>
        throw new NotSupportedException(PausingNotSupported);

    internal const string PausingNotSupported =
        "This source reader does not support pausing or resuming splits which can lead to unaligned splits.\n"
            + "Unaligned splits are splits where the output watermarks of the splits have diverged more than "
            + "the allowed limit.\n"
            + "It is highly discouraged to use unaligned source splits, as this leads to unpredictable\n"
            + "watermark alignment if there is more than a single split per reader. It is recommended to "
            + "implement pausing splits\n"
            + "for this source. At your own risk, you can allow unaligned source splits by setting the\n"
            + "configuration parameter `pipeline.watermark-alignment.allow-unaligned-source-splits' to "
            + "true.\n"
            + "Beware that this configuration parameter will be dropped in a future Flink release.";
}
