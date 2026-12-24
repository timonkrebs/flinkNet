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

namespace FlinkNet.Api.Common.EventTime;

/// <summary>Configuration parameters for watermark alignment.</summary>
[PublicEvolving]
public sealed class WatermarkAlignmentParams
{
    public static readonly WatermarkAlignmentParams WatermarkAlignmentDisabled = new(long.MaxValue, "", 0);

    /// <summary>The update interval of a strategy that does not specify one. In Java, this constant is in
    /// <c>WatermarksWithWatermarkAlignment</c>, which is generic.</summary>
    internal static readonly TimeSpan DefaultUpdateInterval = TimeSpan.FromMilliseconds(1000);

    /// <param name="maxAllowedWatermarkDrift">The maximal drift in milliseconds.</param>
    /// <param name="watermarkGroup">The group of sources whose watermarks are aligned.</param>
    /// <param name="updateInterval">The interval in milliseconds.</param>
    public WatermarkAlignmentParams(long maxAllowedWatermarkDrift, string watermarkGroup, long updateInterval)
    {
        MaxAllowedWatermarkDrift = maxAllowedWatermarkDrift;
        WatermarkGroup = watermarkGroup;
        UpdateInterval = updateInterval;
    }

    public bool IsEnabled => MaxAllowedWatermarkDrift < long.MaxValue;

    public long MaxAllowedWatermarkDrift { get; }

    public string WatermarkGroup { get; }

    public long UpdateInterval { get; }
}
