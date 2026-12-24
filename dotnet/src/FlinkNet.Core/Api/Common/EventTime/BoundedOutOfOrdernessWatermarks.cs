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
using FlinkNet.Util;

namespace FlinkNet.Api.Common.EventTime;

/// <summary>
/// An <see cref="IWatermarkGenerator{T}"/> for situations where records are out of order, but you can place
/// an upper bound on how far the events are out of order. An out-of-order bound B means that once an event
/// with timestamp T was encountered, no events older than <c>T - B</c> will follow any more.
///
/// <para>The watermarks are generated periodically. The delay introduced by this watermark strategy is the
/// periodic interval length, plus the out-of-orderness bound.</para>
/// </summary>
[Public]
public class BoundedOutOfOrdernessWatermarks<T> : IWatermarkGenerator<T>
{
    /// <summary>The maximum out-of-orderness that this watermark generator assumes.</summary>
    private readonly long _outOfOrdernessMillis;

    /// <summary>The maximum timestamp encountered so far.</summary>
    private long _maxTimestamp;

    /// <summary>Creates a new watermark generator with the given out-of-orderness bound.</summary>
    /// <param name="maxOutOfOrderness">The bound for the out-of-orderness of the event timestamps.</param>
    /// <exception cref="ArgumentException">If the bound is negative.</exception>
    public BoundedOutOfOrdernessWatermarks(TimeSpan maxOutOfOrderness)
    {
        if (maxOutOfOrderness < TimeSpan.Zero)
        {
            throw new ArgumentException("maxOutOfOrderness cannot be negative", nameof(maxOutOfOrderness));
        }
        _outOfOrdernessMillis = TimeUtils.ToMillis(maxOutOfOrderness);

        // start so that our lowest watermark would be long.MinValue
        _maxTimestamp = long.MinValue + _outOfOrdernessMillis + 1;
    }

    public virtual void OnEvent(T @event, long eventTimestamp, IWatermarkOutput output)
    {
        _maxTimestamp = Math.Max(_maxTimestamp, eventTimestamp);
    }

    public virtual void OnPeriodicEmit(IWatermarkOutput output)
    {
        output.EmitWatermark(new Watermark(_maxTimestamp - _outOfOrdernessMillis - 1));
    }
}
