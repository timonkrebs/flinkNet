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
/// The watermark strategy defines how to generate <see cref="Watermark"/>s in the stream sources. The
/// strategy is a builder/factory for the <see cref="IWatermarkGenerator{T}"/> that generates the watermarks
/// and the <see cref="ITimestampAssigner{T}"/> which assigns the internal timestamp of a record.
///
/// <para>This interface is split into two parts: 1) methods that an implementor of this interface needs to
/// implement, 2) builder methods for building a strategy on a base strategy. Java's third part, the
/// convenience methods for constructing a strategy, is the class <see cref="WatermarkStrategy"/>.</para>
///
/// <para>Implementors of this interface need only implement
/// <see cref="IWatermarkGeneratorSupplier{T}.CreateWatermarkGenerator"/>. Optionally, you can implement
/// <see cref="ITimestampAssignerSupplier{T}.CreateTimestampAssigner"/>.</para>
///
/// <para>The builder methods, like <see cref="WithIdleness"/> or
/// <see cref="WithTimestampAssigner(ITimestampAssigner{T})"/> create a new strategy that wraps and enriches a
/// base strategy. The strategy on which the method is called is the base strategy. If you implement this
/// interface, you can only call these methods on a variable of the interface type, not on one of your
/// class.</para>
/// </summary>
/// <typeparam name="T">The type of the events.</typeparam>
[Public]
public interface IWatermarkStrategy<T> : ITimestampAssignerSupplier<T>, IWatermarkGeneratorSupplier<T>
{
    // ------------------------------------------------------------------------
    //  Methods that implementors can implement.
    // ------------------------------------------------------------------------

    /// <summary>Instantiates an <see cref="ITimestampAssigner{T}"/> for assigning timestamps according to
    /// this strategy.</summary>
    ITimestampAssigner<T> ITimestampAssignerSupplier<T>.CreateTimestampAssigner(
        TimestampAssignerSupplier.IContext context)
    {
        // By default, this is RecordTimestampAssigner,
        // for cases where records come out of a source with valid timestamps, for example from
        // Kafka.
        return new RecordTimestampAssigner<T>();
    }

    /// <summary>
    /// Provides configuration for watermark alignment of a maximum watermark of multiple
    /// sources/tasks/partitions in the same watermark group. The group may contain completely independent
    /// sources (e.g. File and Kafka).
    ///
    /// <para>Once configured Flink will "pause" consuming from a source/task/partition that is ahead of the
    /// emitted watermark in the group by more than the maxAllowedWatermarkDrift.</para>
    /// </summary>
    [PublicEvolving]
    WatermarkAlignmentParams GetAlignmentParameters() => WatermarkAlignmentParams.WatermarkAlignmentDisabled;

    // ------------------------------------------------------------------------
    //  Builder methods for enriching a base WatermarkStrategy
    // ------------------------------------------------------------------------

    /// <summary>
    /// Creates a new strategy that wraps this strategy but instead uses the given
    /// <see cref="ITimestampAssigner{T}"/> (via an <see cref="ITimestampAssignerSupplier{T}"/>).
    ///
    /// <para>You can use this when an <see cref="ITimestampAssigner{T}"/> needs additional context, for
    /// example access to the metrics system.</para>
    /// </summary>
    IWatermarkStrategy<T> WithTimestampAssigner(ITimestampAssignerSupplier<T> timestampAssigner)
    {
        ArgumentNullException.ThrowIfNull(timestampAssigner);
        return new WatermarkStrategyWithTimestampAssigner<T>(this, timestampAssigner);
    }

    /// <summary>
    /// Creates a new strategy that wraps this strategy but instead uses the timestamp assigner that the given
    /// function creates.
    ///
    /// <para>You can use this when an <see cref="ITimestampAssigner{T}"/> needs additional context, for
    /// example access to the metrics system.</para>
    ///
    /// <code><![CDATA[
    /// IWatermarkStrategy<object> wmStrategy = WatermarkStrategy
    ///     .ForMonotonousTimestamps<object>()
    ///     .WithTimestampAssigner(ctx => new MetricsReportingAssigner(ctx));
    /// ]]></code>
    /// </summary>
    IWatermarkStrategy<T> WithTimestampAssigner(
        Func<TimestampAssignerSupplier.IContext, ITimestampAssigner<T>> timestampAssigner) =>
        WithTimestampAssigner(new DelegateTimestampAssignerSupplier<T>(timestampAssigner));

    /// <summary>Creates a new strategy that wraps this strategy but instead uses the given
    /// <see cref="ITimestampAssigner{T}"/>.</summary>
    IWatermarkStrategy<T> WithTimestampAssigner(ITimestampAssigner<T> timestampAssigner)
    {
        ArgumentNullException.ThrowIfNull(timestampAssigner);
        return WithTimestampAssigner(TimestampAssignerSupplier.Of(timestampAssigner));
    }

    /// <summary>
    /// Creates a new strategy that wraps this strategy but instead uses the given function to assign the
    /// timestamps.
    ///
    /// <para>You can use this in case you want to specify an <see cref="ITimestampAssigner{T}"/> via a lambda
    /// function.</para>
    ///
    /// <code><![CDATA[
    /// IWatermarkStrategy<CustomObject> wmStrategy = WatermarkStrategy
    ///     .ForMonotonousTimestamps<CustomObject>()
    ///     .WithTimestampAssigner((element, timestamp) => element.Timestamp);
    /// ]]></code>
    /// </summary>
    IWatermarkStrategy<T> WithTimestampAssigner(Func<T, long, long> timestampAssigner) =>
        WithTimestampAssigner(TimestampAssignerSupplier.Of(timestampAssigner));

    /// <summary>
    /// Creates a new enriched strategy that also does idleness detection in the created
    /// <see cref="IWatermarkGenerator{T}"/>.
    ///
    /// <para>Add an idle timeout to the watermark strategy. If no records flow in a partition of a stream for
    /// that amount of time, then that partition is considered "idle" and will not hold back the progress of
    /// watermarks in downstream operators.</para>
    ///
    /// <para>Idleness can be important if some partitions have little data and might not have events during
    /// some periods. Without idleness, these streams can stall the overall event time progress of the
    /// application.</para>
    /// </summary>
    /// <exception cref="ArgumentException">If the timeout is zero or negative.</exception>
    IWatermarkStrategy<T> WithIdleness(TimeSpan idleTimeout)
    {
        if (idleTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentException("idleTimeout must be greater than zero", nameof(idleTimeout));
        }
        return new WatermarkStrategyWithIdleness<T>(this, idleTimeout);
    }

    /// <summary>
    /// Creates a new strategy that configures the maximum watermark drift from other sources/tasks/partitions
    /// in the same watermark group. The group may contain completely independent sources (e.g. File and
    /// Kafka).
    ///
    /// <para>Once configured Flink will "pause" consuming from a source/task/partition that is ahead of the
    /// emitted watermark in the group by more than the maxAllowedWatermarkDrift.</para>
    /// </summary>
    /// <param name="watermarkGroup">A group of sources to align watermarks</param>
    /// <param name="maxAllowedWatermarkDrift">Maximal drift, before we pause consuming from the
    /// source/task/partition</param>
    /// <exception cref="ArgumentException">If the drift is negative.</exception>
    [PublicEvolving]
    IWatermarkStrategy<T> WithWatermarkAlignment(string watermarkGroup, TimeSpan maxAllowedWatermarkDrift) =>
        WithWatermarkAlignment(
            watermarkGroup, maxAllowedWatermarkDrift, WatermarkAlignmentParams.DefaultUpdateInterval);

    /// <inheritdoc cref="WithWatermarkAlignment(string, TimeSpan)" path="/summary"/>
    /// <param name="watermarkGroup">A group of sources to align watermarks</param>
    /// <param name="maxAllowedWatermarkDrift">Maximal drift, before we pause consuming from the
    /// source/task/partition</param>
    /// <param name="updateInterval">How often tasks should notify coordinator about the current watermark and
    /// how often the coordinator should announce the maximal aligned watermark.</param>
    /// <exception cref="ArgumentException">If the drift is negative, or the interval is not
    /// positive.</exception>
    [PublicEvolving]
    IWatermarkStrategy<T> WithWatermarkAlignment(
        string watermarkGroup, TimeSpan maxAllowedWatermarkDrift, TimeSpan updateInterval)
    {
        ArgumentNullException.ThrowIfNull(watermarkGroup);
        if (maxAllowedWatermarkDrift < TimeSpan.Zero)
        {
            throw new ArgumentException(
                "maxAllowedWatermarkDrift must be greater than or equal to zero",
                nameof(maxAllowedWatermarkDrift));
        }
        if (updateInterval <= TimeSpan.Zero)
        {
            throw new ArgumentException("updateInterval must be positive", nameof(updateInterval));
        }
        return new WatermarksWithWatermarkAlignment<T>(
            this, watermarkGroup, maxAllowedWatermarkDrift, updateInterval);
    }
}
