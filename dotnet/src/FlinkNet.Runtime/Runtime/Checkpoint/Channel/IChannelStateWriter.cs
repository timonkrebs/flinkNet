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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Runtime.Checkpoint.Channel;

/// <summary>
/// Writes channel state during checkpoint/savepoint.
///
/// <para>PORT NOTE: Java's <c>getAndRemoveWriteResult</c> follows with the handles of the state that it
/// returns.</para>
/// </summary>
[Internal]
public interface IChannelStateWriter : IDisposable
{
    /// <summary>Sequence number for the buffers that were saved during the previous execution attempt; then
    /// restored; and now are to be saved again (as opposed to the buffers received from the upstream or from
    /// the operator).</summary>
    const int SequenceNumberRestored = -1;

    /// <summary>Signifies that buffer sequence number is unknown (e.g. if passing sequence numbers is not
    /// implemented).</summary>
    const int SequenceNumberUnknown = -2;

    public static readonly IChannelStateWriter NoOp = new NoOpChannelStateWriter();

    /// <summary>Initiate write of channel state for the given checkpoint id.</summary>
    void Start(long checkpointId, CheckpointOptions checkpointOptions);

    /// <summary>Add in-flight buffers from the <see cref="InputChannel"/>. Must be called after
    /// <see cref="Start"/> and before <see cref="FinishInput"/>. Buffers are recycled after they are written
    /// or exception occurs.</summary>
    /// <param name="checkpointId">the checkpoint to add the buffers to</param>
    /// <param name="info">the channel that the buffers are from</param>
    /// <param name="startSeqNum">sequence number of the 1st passed buffer. It is intended to use for
    /// incremental snapshots. If no data is passed it is ignored.</param>
    /// <param name="data">zero or more <b>data</b> buffers ordered by their sequence numbers</param>
    /// <seealso cref="SequenceNumberRestored"/>
    /// <seealso cref="SequenceNumberUnknown"/>
    void AddInputData(long checkpointId, InputChannelInfo info, int startSeqNum, IEnumerator<IBuffer> data);

    /// <summary>Add in-flight buffers from the <see cref="ResultSubpartition"/>. Must be called after
    /// <see cref="Start"/> and before <see cref="FinishOutput"/>. Buffers are recycled after they are written
    /// or exception occurs.</summary>
    /// <param name="checkpointId">the checkpoint to add the buffers to</param>
    /// <param name="info">the subpartition that the buffers are from</param>
    /// <param name="startSeqNum">sequence number of the 1st passed buffer. It is intended to use for
    /// incremental snapshots. If no data is passed it is ignored.</param>
    /// <param name="data">zero or more <b>data</b> buffers ordered by their sequence numbers</param>
    /// <exception cref="ArgumentException">if one or more passed buffers
    /// <see cref="IBuffer.IsBuffer">isn't a buffer</see></exception>
    /// <seealso cref="SequenceNumberRestored"/>
    /// <seealso cref="SequenceNumberUnknown"/>
    void AddOutputData(
        long checkpointId, ResultSubpartitionInfo info, int startSeqNum, params IBuffer[] data);

    /// <summary>
    /// Add in-flight bufferFuture from the <see cref="ResultSubpartition"/>. Must be called after
    /// <see cref="Start"/> and before <see cref="FinishOutput"/>. Buffers are recycled after they are written
    /// or exception occurs.
    ///
    /// <para>The method will be called when the unaligned checkpoint is enabled and received an aligned
    /// barrier.</para>
    /// </summary>
    void AddOutputDataFuture(
        long checkpointId, ResultSubpartitionInfo info, int startSeqNum, Task<IReadOnlyList<IBuffer>> data);

    /// <summary>Finalize write of channel state data for the given checkpoint id. Must be called after
    /// <see cref="Start"/> and all of the input data of the given checkpoint added.</summary>
    void FinishInput(long checkpointId);

    /// <summary>Finalize write of channel state data for the given checkpoint id. Must be called after
    /// <see cref="Start"/> and all of the output data of the given checkpoint added.</summary>
    void FinishOutput(long checkpointId);

    /// <summary>Aborts the checkpoint and fails pending result for this checkpoint.</summary>
    /// <param name="checkpointId">the checkpoint to abort</param>
    /// <param name="cause">the reason</param>
    /// <param name="cleanup">true if nobody will ask for the result afterwards.</param>
    void Abort(long checkpointId, Exception cause, bool cleanup);

    /// <summary>
    /// No-op implementation of <see cref="IChannelStateWriter"/>.
    ///
    /// <para>PORT NOTE: Java's keeps the buffers that it gets. The port recycles them, as every writer has
    /// to, because their pool would never get them back otherwise.</para>
    /// </summary>
    private sealed class NoOpChannelStateWriter : IChannelStateWriter
    {
        public void Start(long checkpointId, CheckpointOptions checkpointOptions)
        {
        }

        public void AddInputData(
            long checkpointId, InputChannelInfo info, int startSeqNum, IEnumerator<IBuffer> data) =>
            data.Dispose();

        public void AddOutputData(
            long checkpointId, ResultSubpartitionInfo info, int startSeqNum, params IBuffer[] data)
        {
            foreach (IBuffer buffer in data)
            {
                buffer.RecycleBuffer();
            }
        }

        public void AddOutputDataFuture(
            long checkpointId,
            ResultSubpartitionInfo info,
            int startSeqNum,
            Task<IReadOnlyList<IBuffer>> data) =>
            FutureUtils.ThenRun(
                data,
                () =>
                {
                    if (data.Exception is null)
                    {
                        AddOutputData(checkpointId, info, startSeqNum, [.. data.Result]);
                    }
                });

        public void FinishInput(long checkpointId)
        {
        }

        public void FinishOutput(long checkpointId)
        {
        }

        public void Abort(long checkpointId, Exception cause, bool cleanup)
        {
        }

        public void Dispose()
        {
        }
    }
}
