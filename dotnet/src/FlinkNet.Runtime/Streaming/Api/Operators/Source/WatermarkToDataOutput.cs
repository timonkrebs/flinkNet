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
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using StreamWatermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Streaming.Api.Operators.Source;

/// <summary>An adapter that exposes a <see cref="IWatermarkOutput"/> based on a
/// <see cref="IDataOutput"/>.</summary>
/// <param name="output">Gets the watermarks.</param>
/// <param name="watermarkEmitted">Is told about new watermarks and idleness, or null.</param>
[Internal]
public sealed class WatermarkToDataOutput(
    IDataOutput output, TimestampsAndWatermarks.IWatermarkUpdateListener? watermarkEmitted = null)
    : IWatermarkOutput
{
    private long _maxWatermarkSoFar = long.MinValue;

    private bool _isIdle;

    public void EmitWatermark(Watermark watermark)
    {
        long newWatermark = watermark.Timestamp;
        if (newWatermark <= _maxWatermarkSoFar)
        {
            return;
        }

        _maxWatermarkSoFar = newWatermark;
        watermarkEmitted?.UpdateCurrentEffectiveWatermark(newWatermark);

        MarkActive();
        try
        {
            output.EmitWatermark(new StreamWatermark(newWatermark));
        }
        catch (Exception e) when (ExceptionInChainedOperatorException.ShouldWrap(e))
        {
            throw new ExceptionInChainedOperatorException(e);
        }
    }

    public void MarkIdle() => SetIdle(true, WatermarkStatus.Idle);

    public void MarkActive() => SetIdle(false, WatermarkStatus.Active);

    private void SetIdle(bool isIdle, WatermarkStatus status)
    {
        if (_isIdle == isIdle)
        {
            return;
        }

        try
        {
            output.EmitWatermarkStatus(status);
            watermarkEmitted?.UpdateIdle(isIdle);
            _isIdle = isIdle;
        }
        catch (Exception e) when (ExceptionInChainedOperatorException.ShouldWrap(e))
        {
            throw new ExceptionInChainedOperatorException(e);
        }
    }
}
