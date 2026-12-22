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
using FlinkNet.Api.Common;

namespace FlinkNet.Configuration;

/// <summary>
/// Configuration options for metrics and metric reporters.
///
/// <para>PORT NOTE: only the option that <see cref="ExecutionConfig"/> reads is ported so far; the
/// others follow with the code that reads them.</para>
/// </summary>
[PublicEvolving]
public static class MetricOptions
{
    public static readonly ConfigOption<TimeSpan> LatencyInterval =
        ConfigOptions.Key("metrics.latency.interval")
            .DurationType()
            .DefaultValue(TimeSpan.Zero)
            .WithDescription(
                "Defines the interval at which latency tracking marks are emitted from the sources."
                    + " Disables latency tracking if set to 0 or a negative value. Enabling this feature can significantly"
                    + " impact the performance of the cluster.");
}
