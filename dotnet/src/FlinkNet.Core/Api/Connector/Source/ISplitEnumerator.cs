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

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// The interface for a split enumerator responsible for discovering the source splits, and assigning them to
/// the <see cref="ISourceReader{T, TSplit}"/>.
///
/// <para>It is disposed when the enumerator is closed, in case it holds on to any resources, like threads or
/// network connections.</para>
/// </summary>
/// <typeparam name="TSplit">The type of the splits.</typeparam>
/// <typeparam name="TCheckpoint">The type of the state in a checkpoint.</typeparam>
[Public]
public interface ISplitEnumerator<TSplit, TCheckpoint> : IDisposable, ICheckpointListener
    where TSplit : ISourceSplit
{
    /// <summary>Start the split enumerator.</summary>
    void Start();

    /// <summary>
    /// Handles the request for a split. This method is called when the reader with the given subtask ID calls
    /// the <see cref="ISourceReaderContext.SendSplitRequest"/> method.
    /// </summary>
    /// <param name="subtaskId">The subtask ID of the source reader who sent the source event.</param>
    /// <param name="requesterHostname">Optional, the hostname where the requesting task is running. This can
    /// be used to make split assignments locality-aware.</param>
    void HandleSplitRequest(int subtaskId, string? requesterHostname);

    /// <summary>
    /// Add splits back to the split enumerator. This will only happen when a source reader fails and there
    /// are splits assigned to it after the last successful checkpoint.
    /// </summary>
    /// <param name="splits">The splits to add back to the enumerator for reassignment.</param>
    /// <param name="subtaskId">The ID of the subtask to which the returned splits belong.</param>
    void AddSplitsBack(IList<TSplit> splits, int subtaskId);

    /// <summary>
    /// Add a new source reader with the given subtask ID.
    /// </summary>
    /// <param name="subtaskId">The subtask ID of the new source reader.</param>
    void AddReader(int subtaskId);

    /// <summary>
    /// Creates a snapshot of the state of this split enumerator, to be stored in a checkpoint.
    ///
    /// <para>The snapshot should contain the latest state of the enumerator: It should assume that all
    /// operations that happened before the snapshot have successfully completed. For example all splits
    /// assigned to readers via <see cref="ISplitEnumeratorContext{TSplit}.AssignSplit"/> and
    /// <see cref="ISplitEnumeratorContext{TSplit}.AssignSplits"/> don't need to be included in the snapshot
    /// anymore.</para>
    ///
    /// <para>This method takes the ID of the checkpoint for which the state is snapshotted. Most
    /// implementations should be able to ignore this parameter, because for the contents of the snapshot, it
    /// doesn't matter for which checkpoint it gets created. This parameter can be interesting for source
    /// connectors with external systems where those systems are themselves aware of checkpoints; for example
    /// in cases where the enumerator notifies that system about a specific checkpoint being triggered.</para>
    /// </summary>
    /// <param name="checkpointId">The ID of the checkpoint for which the snapshot is created.</param>
    /// <returns>An object containing the state of the split enumerator.</returns>
    /// <exception cref="Exception">Thrown when the snapshot cannot be taken.</exception>
    TCheckpoint SnapshotState(long checkpointId);

    /// <summary>We have an empty default implementation here because most split enumerators do not have to
    /// implement the method.</summary>
    /// <seealso cref="ICheckpointListener.NotifyCheckpointComplete"/>
    void ICheckpointListener.NotifyCheckpointComplete(long checkpointId)
    {
    }

    /// <summary>
    /// Handles a custom source event from the source reader.
    ///
    /// <para>This method has a default implementation that does nothing, because it is only required to be
    /// implemented by some sources, which have a custom event protocol between reader and enumerator. The
    /// common events for reader registration and split requests are not dispatched to this method, but rather
    /// invoke the <see cref="AddReader"/> and <see cref="HandleSplitRequest"/> methods.</para>
    /// </summary>
    /// <param name="subtaskId">The subtask ID of the source reader who sent the source event.</param>
    /// <param name="sourceEvent">The source event from the source reader.</param>
    void HandleSourceEvent(int subtaskId, ISourceEvent sourceEvent)
    {
    }
}
