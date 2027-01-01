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

using FlinkNet.Api.Common.EventTime;

namespace FlinkNet.Tests.Streaming.Api.Operators.Source;

/// <summary>A test <see cref="IWatermarkGenerator{T}"/> that always emits the timestamp of the last record in
/// <see cref="OnPeriodicEmit"/>.</summary>
public sealed class OnPeriodicTestWatermarkGenerator<T> : IWatermarkGenerator<T>
{
    private long? _lastTimestamp;

    public void OnEvent(T @event, long eventTimestamp, IWatermarkOutput output) =>
        _lastTimestamp = eventTimestamp;

    public void OnPeriodicEmit(IWatermarkOutput output)
    {
        if (_lastTimestamp is { } timestamp)
        {
            output.EmitWatermark(new Watermark(timestamp));
        }
    }
}
