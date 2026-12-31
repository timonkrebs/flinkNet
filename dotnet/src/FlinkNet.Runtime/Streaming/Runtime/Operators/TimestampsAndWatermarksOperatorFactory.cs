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
using FlinkNet.Streaming.Api.Operators;

namespace FlinkNet.Streaming.Runtime.Operators;

/// <summary><see cref="IStreamOperatorFactory{TOut}"/> for
/// <see cref="TimestampsAndWatermarksOperator{T}"/>.</summary>
/// <typeparam name="T">The type of the elements.</typeparam>
public class TimestampsAndWatermarksOperatorFactory<T>
    : AbstractStreamOperatorFactory<T>, IOneInputStreamOperatorFactory<T, T>
{
    private readonly IWatermarkStrategy<T> _watermarkStrategy;

    /// <summary>Whether to emit intermediate watermarks or only one final watermark at the end of
    /// input.</summary>
    private readonly bool _emitProgressiveWatermarks;

    public TimestampsAndWatermarksOperatorFactory(
        IWatermarkStrategy<T> watermarkStrategy, bool emitProgressiveWatermarks)
    {
        ArgumentNullException.ThrowIfNull(watermarkStrategy);
        _watermarkStrategy = watermarkStrategy;
        _emitProgressiveWatermarks = emitProgressiveWatermarks;
    }

    public override IStreamOperator<T> CreateStreamOperator(StreamOperatorParameters<T> parameters) =>
        new TimestampsAndWatermarksOperator<T>(parameters, _watermarkStrategy, _emitProgressiveWatermarks);

    public override Type StreamOperatorClass => typeof(TimestampsAndWatermarksOperator<T>);
}
