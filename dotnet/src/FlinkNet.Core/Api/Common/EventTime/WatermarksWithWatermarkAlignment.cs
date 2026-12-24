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

/// <summary>A helper class to pass a watermark group and max allowed watermark drift to the
/// runtime.</summary>
[Internal]
internal sealed class WatermarksWithWatermarkAlignment<T> : IWatermarkStrategy<T>
{
    private readonly IWatermarkStrategy<T> _strategy;

    private readonly string _watermarkGroup;

    private readonly TimeSpan _maxAllowedWatermarkDrift;

    private readonly TimeSpan _updateInterval;

    public WatermarksWithWatermarkAlignment(
        IWatermarkStrategy<T> strategy,
        string watermarkGroup,
        TimeSpan maxAllowedWatermarkDrift,
        TimeSpan updateInterval)
    {
        _strategy = strategy;
        _watermarkGroup = watermarkGroup;
        _maxAllowedWatermarkDrift = maxAllowedWatermarkDrift;
        _updateInterval = updateInterval;
    }

    public ITimestampAssigner<T> CreateTimestampAssigner(TimestampAssignerSupplier.IContext context) =>
        _strategy.CreateTimestampAssigner(context);

    public IWatermarkGenerator<T> CreateWatermarkGenerator(WatermarkGeneratorSupplier.IContext context) =>
        _strategy.CreateWatermarkGenerator(context);

    public WatermarkAlignmentParams GetAlignmentParameters() =>
        new(
            TimeUtils.ToMillis(_maxAllowedWatermarkDrift),
            _watermarkGroup,
            TimeUtils.ToMillis(_updateInterval));
}
