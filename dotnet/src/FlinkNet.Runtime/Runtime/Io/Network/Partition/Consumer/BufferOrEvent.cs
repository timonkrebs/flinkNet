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

using System.Globalization;
using FlinkNet.Annotations;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>Either type for <see cref="IBuffer"/> or <see cref="AbstractEvent"/> instances tagged with the
/// channel index, from which they were received.</summary>
public class BufferOrEvent
{
    public BufferOrEvent(
        IBuffer buffer, InputChannelInfo channelInfo, bool moreAvailable, bool morePriorityEvents)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        Buffer = buffer;
        ChannelInfo = channelInfo;
        MoreAvailable = moreAvailable;
        Size = buffer.Size;
        MorePriorityEvents = morePriorityEvents;
    }

    public BufferOrEvent(
        AbstractEvent @event,
        bool hasPriority,
        InputChannelInfo channelInfo,
        bool moreAvailable,
        int size,
        bool morePriorityEvents)
    {
        ArgumentNullException.ThrowIfNull(@event);
        Event = @event;
        HasPriority = hasPriority;
        ChannelInfo = channelInfo;
        MoreAvailable = moreAvailable;
        Size = size;
        MorePriorityEvents = morePriorityEvents;
    }

    [VisibleForTesting]
    public BufferOrEvent(IBuffer buffer, InputChannelInfo channelInfo)
        : this(buffer, channelInfo, moreAvailable: true, morePriorityEvents: false)
    {
    }

    [VisibleForTesting]
    public BufferOrEvent(AbstractEvent @event, InputChannelInfo channelInfo)
        : this(
            @event, hasPriority: false, channelInfo, moreAvailable: true, size: 0, morePriorityEvents: false)
    {
    }

    [System.Diagnostics.CodeAnalysis.MemberNotNullWhen(true, nameof(Buffer))]
    public bool IsBuffer => Buffer is not null;

    [System.Diagnostics.CodeAnalysis.MemberNotNullWhen(true, nameof(Event))]
    public bool IsEvent => Event is not null;

    /// <summary>The buffer, or null if this is an event.</summary>
    public IBuffer? Buffer { get; }

    /// <summary>The event, or null if this is a buffer.</summary>
    public AbstractEvent? Event { get; }

    public InputChannelInfo ChannelInfo { get; set; }

    /// <summary>Indicate availability of further instances for the union input gate. This is not needed
    /// outside of the input gate unioning logic.</summary>
    public bool MoreAvailable { get; set; }

    public bool MorePriorityEvents { get; }

    public int Size { get; }

    public bool HasPriority { get; }

    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"BufferOrEvent [{(IsBuffer ? Buffer : $"{Event} (prio={(HasPriority ? "true" : "false")})")}, "
                + $"channelInfo = {ChannelInfo}, size = {Size}]");
}
