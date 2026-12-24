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
using FlinkNet.Metrics;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Api.Common.EventTime;

/// <summary>The members of Java's <c>WatermarkGeneratorSupplier</c> that do not depend on the type of the
/// events.</summary>
[PublicEvolving]
public static class WatermarkGeneratorSupplier
{
    /// <summary>Additional information available to
    /// <see cref="IWatermarkGeneratorSupplier{T}.CreateWatermarkGenerator"/>. This can be access to an
    /// <see cref="IMetricGroup"/>, for example.</summary>
    public interface IContext
    {
        /// <summary>
        /// Returns the metric group for the context in which the created
        /// <see cref="IWatermarkGenerator{T}"/> is used.
        ///
        /// <para>Instances of this class can be used to register new metrics with Flink and to create a
        /// nested hierarchy based on the group names. See <see cref="IMetricGroup"/> for more information
        /// for the metrics system.</para>
        /// </summary>
        IMetricGroup GetMetricGroup();

        /// <summary>Returns an <see cref="IRelativeClock"/> that hides periods when input was not active and
        /// the <see cref="IWatermarkGenerator{T}"/> could not have been executed due to execution being
        /// blocked by the runtime. For example a backpressure or watermark alignment blocking the
        /// progress.</summary>
        IRelativeClock GetInputActivityClock();
    }
}
