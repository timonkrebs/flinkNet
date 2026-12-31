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
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Streaming.Api.Operators.Source;

/// <summary>The part of Java's <c>TimestampsAndWatermarks</c> that doesn't depend on the type of the
/// records.</summary>
[Internal]
public static class TimestampsAndWatermarks
{
    /// <summary>Creates the logic for programs that need watermarks while they are running.</summary>
    /// <param name="watermarkStrategy">Creates the timestamps and watermarks.</param>
    /// <param name="metrics">The metrics that the strategy can use.</param>
    /// <param name="timeService">Calls the generators periodically.</param>
    /// <param name="periodicWatermarkIntervalMillis">The time between two of these calls.</param>
    /// <param name="mainInputActivityClock">The clock that is paused while the source can't emit
    /// records.</param>
    /// <param name="clock">The clock for the splits.</param>
    /// <param name="taskIOMetricGroup">Tells the clocks of the splits when the task is back
    /// pressured.</param>
    public static ITimestampsAndWatermarks<T> CreateProgressiveEventTimeLogic<T>(
        IWatermarkStrategy<T> watermarkStrategy,
        IMetricGroup metrics,
        IProcessingTimeService timeService,
        long periodicWatermarkIntervalMillis,
        IRelativeClock mainInputActivityClock,
        Clock clock,
        TaskIOMetricGroup taskIOMetricGroup) =>
        new ProgressiveTimestampsAndWatermarks<T>(
            watermarkStrategy.CreateTimestampAssigner(
                new TimestampsAndWatermarksContext(metrics, mainInputActivityClock)),
            watermarkStrategy,
            metrics,
            timeService,
            periodicWatermarkIntervalMillis,
            mainInputActivityClock,
            clock,
            taskIOMetricGroup);

    /// <summary>Creates the logic for programs that only need timestamps.</summary>
    public static ITimestampsAndWatermarks<T> CreateNoOpEventTimeLogic<T>(
        IWatermarkStrategy<T> watermarkStrategy, IMetricGroup metrics, IRelativeClock inputActivityClock) =>
        new NoOpTimestampsAndWatermarks<T>(
            watermarkStrategy.CreateTimestampAssigner(
                new TimestampsAndWatermarksContext(metrics, inputActivityClock)));

    /// <summary>Lets the owner/creator of the output know about latest emitted watermark.</summary>
    [Internal]
    public interface IWatermarkUpdateListener
    {
        /// <summary>It should be called once the idle is changed.</summary>
        void UpdateIdle(bool isIdle);

        /// <summary>Update the effective watermark. If an output becomes idle, please call
        /// <see cref="UpdateIdle"/> instead of update the watermark to <see cref="long.MaxValue"/>. Because
        /// the output needs to distinguish between idle and real watermark.</summary>
        void UpdateCurrentEffectiveWatermark(long watermark);

        /// <summary>Notifies about changes to per split watermarks.</summary>
        void UpdateCurrentSplitWatermark(string splitId, long watermark);

        /// <summary>Notifies about changes to per split idleness.</summary>
        void UpdateCurrentSplitIdle(string splitId, bool idle);

        /// <summary>Notifies that split has finished.</summary>
        void SplitFinished(string splitId);
    }
}
