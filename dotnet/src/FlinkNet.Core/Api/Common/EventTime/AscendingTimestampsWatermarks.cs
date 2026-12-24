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

/// <summary>
/// A watermark generator that assumes monotonically ascending timestamps within the stream split and
/// periodically generates watermarks based on that assumption.
///
/// <para>The current watermark is always one before the latest (highest) timestamp, because we assume that
/// more records with the same timestamp may still follow.</para>
///
/// <para>The watermarks are generated periodically and tightly follow the latest timestamp in the data. The
/// delay introduced by this strategy is mainly the periodic interval in which the watermarks are generated,
/// which can be configured via <see cref="ExecutionConfig.SetAutoWatermarkInterval(long)"/>.</para>
/// </summary>
[Public]
public class AscendingTimestampsWatermarks<T> : BoundedOutOfOrdernessWatermarks<T>
{
    /// <summary>Creates a new watermark generator for ascending timestamps.</summary>
    public AscendingTimestampsWatermarks()
        : base(TimeSpan.Zero)
    {
    }
}
