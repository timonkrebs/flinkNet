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

using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Event;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>
/// An input gate consumes one or more partitions of a single produced intermediate result.
///
/// <para>Each intermediate result is partitioned over its producing parallel subtasks; each of these
/// partitions is furthermore partitioned into one or more subpartitions.</para>
///
/// <para>As an example, consider a map-reduce program, where the map operator produces data and the reduce
/// operator consumes the produced data.</para>
///
/// <code>
/// +-----+              +---------------------+              +--------+
/// | Map | = produce => | Intermediate Result | &lt;= consume = | Reduce |
/// +-----+              +---------------------+              +--------+
/// </code>
///
/// <para>When deploying such a program in parallel, the intermediate result will be partitioned over its
/// producing parallel subtasks; each of these partitions is furthermore partitioned into one or more
/// subpartitions.</para>
///
/// <code>
///                            Intermediate result
///               +-----------------------------------------+
///               |                      +----------------+ |              +-----------------------+
/// +-------+     | +-------------+  +=> | Subpartition 1 | | &lt;=======+=== | Input Gate | Reduce 1 |
/// | Map 1 | ==> | | Partition 1 | =|   +----------------+ |         |    +-----------------------+
/// +-------+     | +-------------+  +=> | Subpartition 2 | | &lt;==+    |
///               |                      +----------------+ |    |    | Subpartition request
///               |                                         |    |    |
///               |                      +----------------+ |    |    |
/// +-------+     | +-------------+  +=> | Subpartition 1 | | &lt;==+====+
/// | Map 2 | ==> | | Partition 2 | =|   +----------------+ |    |         +-----------------------+
/// +-------+     | +-------------+  +=> | Subpartition 2 | | &lt;==+======== | Input Gate | Reduce 2 |
///               |                      +----------------+ |              +-----------------------+
///               +-----------------------------------------+
/// </code>
///
/// <para>In the above example, two map subtasks produce the intermediate result in parallel, resulting in two
/// partitions (Partition 1 and 2). Each of these partitions is further partitioned into two subpartitions --
/// one for each parallel reduce subtask. As shown in the Figure, each reduce task will have an input gate
/// attached to it. This will provide its input, which will consist of one subpartition from each partition of
/// the intermediate result.</para>
/// </summary>
public abstract class InputGate : IPullingAsyncDataInput<BufferOrEvent>, IDisposable, IChannelStateHolder
{
    protected internal AvailabilityHelper AvailabilityHelper { get; } = new();

    protected internal AvailabilityHelper PriorityAvailabilityHelper { get; } = new();

    public virtual void SetChannelStateWriter(IChannelStateWriter channelStateWriter)
    {
        for (int index = 0; index < NumberOfInputChannels; index++)
        {
            if (GetChannel(index) is IChannelStateHolder channel)
            {
                channel.SetChannelStateWriter(channelStateWriter);
            }
        }
    }

    public abstract int NumberOfInputChannels { get; }

    public abstract bool IsFinished { get; }

    public abstract EndOfDataStatus HasReceivedEndOfData();

    /// <summary>
    /// Blocking call waiting for next <see cref="BufferOrEvent"/>.
    ///
    /// <para>Note: It should be guaranteed that the previous returned buffer has been recycled before getting
    /// next one.</para>
    /// </summary>
    /// <returns>null if <see cref="IsFinished"/> returns true.</returns>
    /// <exception cref="ThreadInterruptedException">if the thread is interrupted while it waits</exception>
    public abstract BufferOrEvent? GetNext();

    /// <summary>
    /// Poll the <see cref="BufferOrEvent"/>.
    ///
    /// <para>Note: It should be guaranteed that the previous returned buffer has been recycled before polling
    /// next one.</para>
    /// </summary>
    /// <returns>null if there is no data to return or if <see cref="IsFinished"/> returns true.</returns>
    public abstract BufferOrEvent? PollNext();

    public abstract void SendTaskEvent(TaskEvent @event);

    /// <returns>a future that is completed if there are more records available. If there are more records
    /// available immediately, <see cref="IAvailabilityProvider.Available"/> should be returned. Previously
    /// returned not completed futures should become completed once there are more records
    /// available.</returns>
    public virtual Task GetAvailableFuture() => AvailabilityHelper.GetAvailableFuture();

    public abstract void ResumeGateConsumption();

    public abstract void ResumeConsumption(InputChannelInfo channelInfo);

    public abstract void AcknowledgeAllRecordsProcessed(InputChannelInfo channelInfo);

    /// <summary>Returns the channel of this gate.</summary>
    public abstract InputChannel GetChannel(int channelIndex);

    /// <summary>Returns the channel infos of this gate.</summary>
    public virtual IReadOnlyList<InputChannelInfo> GetChannelInfos() =>
        [.. Enumerable.Range(0, NumberOfInputChannels).Select(index => GetChannel(index).ChannelInfo)];

    /// <summary>Notifies when a priority event has been enqueued. If this future is queried from task thread,
    /// it is guaranteed that a priority event is available and retrieved through
    /// <see cref="GetNext"/>.</summary>
    public virtual Task GetPriorityEventAvailableFuture() => PriorityAvailabilityHelper.GetAvailableFuture();

    /// <summary>Simple pojo for INPUT, DATA and moreAvailable.</summary>
    private protected readonly record struct InputWithData<TInput, TData>(
        TInput Input, TData Data, bool MoreAvailable, bool MorePriorityEvents);

    /// <summary>Setup gate, potentially heavy-weight, blocking operation comparing to just
    /// creation.</summary>
    public abstract void Setup();

    public abstract void RequestPartitions();

    public abstract Task GetStateConsumedFuture();

    /// <summary>Returns a future that completes when buffer filtering is complete for all channels. This
    /// future completes before <see cref="GetStateConsumedFuture"/>, enabling earlier RUNNING state
    /// transition when unaligned checkpoint during recovery is enabled.</summary>
    public abstract Task GetBufferFilteringCompleteFuture();

    public abstract void FinishReadRecoveredState();

    /// <summary>Releases all resources of the gate.</summary>
    public abstract void Dispose();
}
