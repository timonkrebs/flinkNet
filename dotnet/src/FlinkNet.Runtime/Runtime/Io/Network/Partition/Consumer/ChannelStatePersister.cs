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
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>Helper class for persisting channel state via <see cref="IChannelStateWriter"/>. It is not thread
/// safe.</summary>
public sealed class ChannelStatePersister
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(ChannelStatePersister));

    private readonly InputChannelInfo _channelInfo;

    private readonly IChannelStateWriter _channelStateWriter;

    private CheckpointStatus _checkpointStatus = CheckpointStatus.Completed;

    private long _lastSeenBarrier = -1L;

    internal ChannelStatePersister(IChannelStateWriter channelStateWriter, InputChannelInfo channelInfo)
    {
        ArgumentNullException.ThrowIfNull(channelStateWriter);
        _channelStateWriter = channelStateWriter;
        _channelInfo = channelInfo;
    }

    private enum CheckpointStatus
    {
        Completed,
        BarrierPending,
        BarrierReceived,
    }

    internal bool HasBarrierReceived => _checkpointStatus == CheckpointStatus.BarrierReceived;

    internal void StartPersisting(long barrierId, IReadOnlyCollection<IBuffer> knownBuffers)
    {
        LogEvent("startPersisting", barrierId);
        if (_checkpointStatus == CheckpointStatus.BarrierReceived && _lastSeenBarrier > barrierId)
        {
            // PORT NOTE: Java doesn't recycle the buffers here.
            foreach (IBuffer buffer in knownBuffers)
            {
                buffer.RecycleBuffer();
            }
            throw new CheckpointException(
                $"Barrier for newer checkpoint {_lastSeenBarrier} has already been received compared to the "
                    + $"requested checkpoint {barrierId}",
                CheckpointFailureReason.CheckpointSubsumed); // currently, at most one active unaligned
        }
        if (_lastSeenBarrier < barrierId)
        {
            // Regardless of the current status, if we are notified about a more recent
            // checkpoint then we have seen so far, always mark that this more recent barrier is
            // pending.
            // BarrierReceived status can happen if we have seen an older barrier, that probably
            // has not yet been processed by the task, but task is now notifying us that checkpoint
            // has started for even newer checkpoint. We should spill the knownBuffers and mark that
            // we are waiting for that newer barrier to arrive
            _checkpointStatus = CheckpointStatus.BarrierPending;
            _lastSeenBarrier = barrierId;
        }
        if (knownBuffers.Count > 0)
        {
            _channelStateWriter.AddInputData(
                barrierId,
                _channelInfo,
                IChannelStateWriter.SequenceNumberUnknown,
                CloseableIterators.FromList(knownBuffers, buffer => buffer.RecycleBuffer()));
        }
    }

    internal void StopPersisting(long id)
    {
        LogEvent("stopPersisting", id);
        if (id >= _lastSeenBarrier)
        {
            _checkpointStatus = CheckpointStatus.Completed;
            _lastSeenBarrier = id;
        }
    }

    internal void MaybePersist(IBuffer buffer)
    {
        if (_checkpointStatus == CheckpointStatus.BarrierPending && buffer.IsBuffer)
        {
            _channelStateWriter.AddInputData(
                _lastSeenBarrier,
                _channelInfo,
                IChannelStateWriter.SequenceNumberUnknown,
                CloseableIterators.OfElement(buffer.RetainBuffer(), retained => retained.RecycleBuffer()));
        }
    }

    /// <returns>the id of the checkpoint if the buffer has a barrier, or announces one</returns>
    internal long? CheckForBarrier(IBuffer buffer)
    {
        switch (ParseEvent(buffer))
        {
            case CheckpointBarrier barrier:
                long expectedBarrierId = _checkpointStatus == CheckpointStatus.Completed
                    ? _lastSeenBarrier + 1
                    : _lastSeenBarrier;
                if (barrier.Id >= expectedBarrierId)
                {
                    LogEvent("found barrier", barrier.Id);
                    _checkpointStatus = CheckpointStatus.BarrierReceived;
                    _lastSeenBarrier = barrier.Id;
                    return _lastSeenBarrier;
                }
                LogEvent("ignoring barrier", barrier.Id);
                return null;

            // NOTE: only remote channels
            case EventAnnouncement { AnnouncedEvent: CheckpointBarrier announcedBarrier }:
                LogEvent("found announcement for barrier", announcedBarrier.Id);
                return announcedBarrier.Id;

            default:
                return null;
        }
    }

    private void LogEvent(string @event, long barrierId) =>
        Log.LogDebug(
            "{Event} {BarrierId}, lastSeenBarrier = {LastSeenBarrier} ({CheckpointStatus}) @ {ChannelInfo}",
            @event,
            barrierId,
            _lastSeenBarrier,
            _checkpointStatus,
            _channelInfo);

    /// <summary>Parses the buffer as an event, or returns null if it has data.</summary>
    private static AbstractEvent? ParseEvent(IBuffer buffer)
    {
        if (buffer.IsBuffer)
        {
            return null;
        }

        AbstractEvent @event = EventSerializer.FromBuffer(buffer);
        // reset the buffer because it would be deserialized again in SingleInputGate while
        // getting next buffer.
        // we can further improve to avoid double deserialization in the future.
        buffer.ReaderIndex = 0;
        return @event;
    }

    public override string ToString() =>
        FormattableString.Invariant(
            $"ChannelStatePersister(lastSeenBarrier={_lastSeenBarrier} ({_checkpointStatus}))");
}
