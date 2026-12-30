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

using FlinkNet.Runtime.Io.Network.Partition;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Test implementation of <see cref="IBufferAvailabilityListener"/>, which counts the
/// notifications.</summary>
public sealed class AwaitableBufferAvailabilityListener : IBufferAvailabilityListener
{
    private long _numNotifications;
    private long _numPriorityEvents;

    public long NumNotifications => Interlocked.Read(ref _numNotifications);

    public long NumPriorityEvents => Interlocked.Read(ref _numPriorityEvents);

    public int LastPrioritySequenceNumber { get; private set; } = -1;

    public void NotifyDataAvailable(IResultSubpartitionView view) =>
        Interlocked.Increment(ref _numNotifications);

    public void NotifyPriorityEvent(int prioritySequenceNumber)
    {
        LastPrioritySequenceNumber = prioritySequenceNumber;
        Interlocked.Increment(ref _numPriorityEvents);
    }
}
