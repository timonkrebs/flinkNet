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
using FlinkNet.Metrics;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Streaming.Api.Operators.Source;

/// <summary>A simple implementation of a context that is both
/// <see cref="TimestampAssignerSupplier.IContext"/> and
/// <see cref="WatermarkGeneratorSupplier.IContext"/>.</summary>
/// <param name="metricGroup">The metrics that a strategy can use.</param>
/// <param name="inputActivityClock">The clock that is paused while no records can arrive.</param>
[Internal]
public sealed class TimestampsAndWatermarksContext(
    IMetricGroup metricGroup, IRelativeClock inputActivityClock)
    : TimestampAssignerSupplier.IContext, WatermarkGeneratorSupplier.IContext
{
    public IMetricGroup GetMetricGroup() => metricGroup;

    public IRelativeClock GetInputActivityClock() => inputActivityClock;
}
