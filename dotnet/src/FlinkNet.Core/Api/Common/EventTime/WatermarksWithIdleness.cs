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
using FlinkNet.Util.Clocks;

namespace FlinkNet.Api.Common.EventTime;

/// <summary>An <see cref="IWatermarkGenerator{T}"/> that adds idleness detection to another one. If no events
/// come within a certain time (timeout duration) then this generator marks the stream as idle, until the
/// next watermark is generated.</summary>
[Public]
public class WatermarksWithIdleness<T> : IWatermarkGenerator<T>
{
    private readonly IWatermarkGenerator<T> _watermarks;

    private readonly IdlenessTimer _idlenessTimer;

    private bool _isIdleNow;

    /// <summary>Creates a new generator that adds idleness detection with the given timeout to the given
    /// generator.</summary>
    /// <param name="watermarks">The original watermark generator.</param>
    /// <param name="idleTimeout">The timeout for the idleness detection.</param>
    /// <param name="clock">The clock that will be used to measure idleness period. It is expected that this
    /// clock will hide periods when this <see cref="IWatermarkGenerator{T}"/> has been blocked from making
    /// any progress despite availability of records on the input.</param>
    /// <exception cref="ArgumentException">If the timeout is zero or negative.</exception>
    public WatermarksWithIdleness(
        IWatermarkGenerator<T> watermarks, TimeSpan idleTimeout, IRelativeClock clock)
    {
        ArgumentNullException.ThrowIfNull(watermarks);
        ArgumentNullException.ThrowIfNull(clock);
        if (idleTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentException("idleTimeout must be greater than zero", nameof(idleTimeout));
        }
        _watermarks = watermarks;
        _idlenessTimer = new IdlenessTimer(clock, idleTimeout);
    }

    public virtual void OnEvent(T @event, long eventTimestamp, IWatermarkOutput output)
    {
        _watermarks.OnEvent(@event, eventTimestamp, output);
        _idlenessTimer.Activity();
        _isIdleNow = false;
    }

    public virtual void OnPeriodicEmit(IWatermarkOutput output)
    {
        if (!_idlenessTimer.CheckIfIdle())
        {
            _watermarks.OnPeriodicEmit(output);
        }
        else if (!_isIdleNow)
        {
            output.MarkIdle();
            _isIdleNow = true;
        }
    }
}
