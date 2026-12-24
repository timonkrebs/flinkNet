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
/// The <c>IWatermarkGenerator</c> generates watermarks either based on events or periodically (in a fixed
/// interval).
///
/// <para><b>Note:</b> This generator subsumes Java's previous distinction between the
/// <c>AssignerWithPunctuatedWatermarks</c> and the <c>AssignerWithPeriodicWatermarks</c>.</para>
/// </summary>
/// <typeparam name="T">The type of the events.</typeparam>
[Public]
public interface IWatermarkGenerator<T>
{
    /// <summary>Called for every event, allows the watermark generator to examine and remember the event
    /// timestamps, or to emit a watermark based on the event itself.</summary>
    void OnEvent(T @event, long eventTimestamp, IWatermarkOutput output);

    /// <summary>
    /// Called periodically, and might emit a new watermark, or not.
    ///
    /// <para>The interval in which this method is called and watermarks are generated depends on
    /// <see cref="ExecutionConfig.AutoWatermarkInterval"/>.</para>
    /// </summary>
    void OnPeriodicEmit(IWatermarkOutput output);
}
