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

using FlinkNet.Runtime.Concurrent;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>
/// Abstracts the notification of the availability futures of <see cref="InputGate"/>s.
///
/// <para>Should be created and closed outside of the lock.</para>
/// </summary>
internal sealed class GateNotificationHelper(InputGate inputGate, object availabilityMonitor) : IDisposable
{
    private TaskCompletionSource? _toNotifyPriority;

    private TaskCompletionSource? _toNotify;

    public void Dispose()
    {
        FutureUtils.Complete(_toNotifyPriority);
        FutureUtils.Complete(_toNotify);
    }

    /// <summary>Must be called under lock to ensure integrity of the priority availability.</summary>
    public void NotifyPriority() =>
        _toNotifyPriority = inputGate.PriorityAvailabilityHelper.GetUnavailableToResetAvailable();

    /// <summary>Must be called under lock to ensure integrity of the availability and allow
    /// notification.</summary>
    public void NotifyDataAvailable()
    {
        Monitor.PulseAll(availabilityMonitor);
        _toNotify = inputGate.AvailabilityHelper.GetUnavailableToResetAvailable();
    }
}
