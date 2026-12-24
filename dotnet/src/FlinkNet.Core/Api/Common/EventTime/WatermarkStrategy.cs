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

/// <summary>Convenience methods for constructing an <see cref="IWatermarkStrategy{T}"/> for common built-in
/// strategies or based on an <see cref="IWatermarkGeneratorSupplier{T}"/>. In Java, these are static methods
/// of the interface.</summary>
[Public]
public static class WatermarkStrategy
{
    /// <summary>
    /// Creates a watermark strategy for situations with monotonously ascending timestamps.
    ///
    /// <para>The watermarks are generated periodically and tightly follow the latest timestamp in the data.
    /// The delay introduced by this strategy is mainly the periodic interval in which the watermarks are
    /// generated.</para>
    /// </summary>
    /// <seealso cref="AscendingTimestampsWatermarks{T}"/>
    public static IWatermarkStrategy<T> ForMonotonousTimestamps<T>() =>
        ForGenerator(_ => new AscendingTimestampsWatermarks<T>());

    /// <summary>
    /// Creates a watermark strategy for situations where records are out of order, but you can place an upper
    /// bound on how far the events are out of order. An out-of-order bound B means that once an event with
    /// timestamp T was encountered, no events older than <c>T - B</c> will follow any more.
    ///
    /// <para>The watermarks are generated periodically. The delay introduced by this watermark strategy is
    /// the periodic interval length, plus the out of orderness bound.</para>
    /// </summary>
    /// <seealso cref="BoundedOutOfOrdernessWatermarks{T}"/>
    public static IWatermarkStrategy<T> ForBoundedOutOfOrderness<T>(TimeSpan maxOutOfOrderness) =>
        ForGenerator(_ => new BoundedOutOfOrdernessWatermarks<T>(maxOutOfOrderness));

    /// <summary>Creates a watermark strategy based on an existing
    /// <see cref="IWatermarkGeneratorSupplier{T}"/>.</summary>
    public static IWatermarkStrategy<T> ForGenerator<T>(IWatermarkGeneratorSupplier<T> generatorSupplier)
    {
        ArgumentNullException.ThrowIfNull(generatorSupplier);
        return ForGenerator(generatorSupplier.CreateWatermarkGenerator);
    }

    /// <summary>
    /// Creates a watermark strategy based on a function that creates the generator.
    ///
    /// <code><![CDATA[
    /// WatermarkStrategy.ForGenerator(ctx => new MyWatermarkGenerator());
    /// ]]></code>
    /// </summary>
    public static IWatermarkStrategy<T> ForGenerator<T>(
        Func<WatermarkGeneratorSupplier.IContext, IWatermarkGenerator<T>> generatorSupplier) =>
        new DelegateWatermarkStrategy<T>(generatorSupplier);

    /// <summary>Creates a watermark strategy that generates no watermarks at all. This may be useful in
    /// scenarios that do pure processing-time based stream processing.</summary>
    public static IWatermarkStrategy<T> NoWatermarks<T>() =>
        ForGenerator(_ => new NoWatermarksGenerator<T>());
}
