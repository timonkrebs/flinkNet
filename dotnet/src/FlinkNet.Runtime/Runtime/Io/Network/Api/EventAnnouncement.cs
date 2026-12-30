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

using FlinkNet.Runtime.Event;

namespace FlinkNet.Runtime.Io.Network.Api;

/// <summary>
/// <see cref="EventAnnouncement"/> is announcing presence or receiving of an <see cref="AbstractEvent"/>.
/// That <see cref="AnnouncedEvent"/> is identified by it's sequence number.
/// </summary>
public sealed class EventAnnouncement(AbstractEvent announcedEvent, int sequenceNumber) : RuntimeEvent
{
    public AbstractEvent AnnouncedEvent { get; } = announcedEvent;

    public int SequenceNumber { get; } = sequenceNumber;

    public override bool Equals(object? obj) =>
        obj is EventAnnouncement that
            && Equals(AnnouncedEvent, that.AnnouncedEvent)
            && SequenceNumber == that.SequenceNumber;

    public override int GetHashCode() => HashCode.Combine(AnnouncedEvent, SequenceNumber);

    public override string ToString() =>
        FormattableString.Invariant($"Announcement of [{AnnouncedEvent}] at {SequenceNumber}");
}
