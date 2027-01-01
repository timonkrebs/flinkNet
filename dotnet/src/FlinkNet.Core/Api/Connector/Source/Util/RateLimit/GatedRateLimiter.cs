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
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Api.Connector.Source.Util.RateLimit;

/// <summary>
/// An implementation of <see cref="IRateLimiter{TSplit}"/> that completes a defined number of requests
/// in-between the external notification events. The first cycle completes immediately, without waiting for
/// the external notifications.
/// </summary>
[Internal]
public sealed class GatedRateLimiter : IRateLimiter<ISourceSplit>
{
    private readonly int _capacityPerCycle;
    private int _capacityLeft;

    // The request that waits for the next cycle, and the number of its events.
    [NonSerialized]
    private TaskCompletionSource? _waitingRequest;
    private int _waitingEvents;

    /// <summary>
    /// Instantiates a new rate limiter.
    /// </summary>
    /// <param name="capacityPerCycle">The number of completed requests per cycle.</param>
    public GatedRateLimiter(int capacityPerCycle)
    {
        if (capacityPerCycle <= 0)
        {
            throw new ArgumentException("Capacity per cycle has to be a positive number.");
        }
        _capacityPerCycle = capacityPerCycle;
        _capacityLeft = capacityPerCycle;
    }

    /// <inheritdoc/>
    public Task Acquire(int numberOfEvents)
    {
        if (_capacityLeft > 0)
        {
            _capacityLeft -= numberOfEvents;
            return Task.CompletedTask;
        }
        _waitingEvents = numberOfEvents;
        _waitingRequest = new TaskCompletionSource();
        return _waitingRequest.Task;
    }

    /// <summary>
    /// Starts the next cycle.
    ///
    /// <para>PORT NOTE: no request has to be made before. In Java, this is a
    /// <c>NullPointerException</c>.</para>
    /// </summary>
    public void NotifyCheckpointComplete(long checkpointId)
    {
        _capacityLeft = _capacityPerCycle;
        if (_waitingRequest is { } request)
        {
            _capacityLeft -= _waitingEvents;
            _waitingRequest = null;
            using (Interruption.Delay())
            {
                request.SetResult();
            }
        }
    }
}
