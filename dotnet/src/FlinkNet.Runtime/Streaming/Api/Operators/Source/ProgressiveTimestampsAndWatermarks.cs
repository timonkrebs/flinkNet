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
using FlinkNet.Api.Connector.Source;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Streaming.Api.Operators.Util;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Streaming.Api.Operators.Source;

/// <summary>
/// An implementation of <see cref="ITimestampsAndWatermarks{T}"/> that does periodic watermark emission and
/// keeps track of watermarks on a per-split basis. This should be used in execution contexts where watermarks
/// are important for efficiency/correctness, for example in STREAMING execution mode.
/// </summary>
/// <typeparam name="T">The type of the emitted records.</typeparam>
/// <param name="timestampAssigner">Assigns timestamps to the records.</param>
/// <param name="watermarksFactory">Creates a generator of watermarks for each split, and one for records that
/// don't belong to a split.</param>
/// <param name="metrics">The metrics that the generators can use.</param>
/// <param name="timeService">Calls the generators periodically.</param>
/// <param name="periodicWatermarkIntervalMillis">The time between two of these calls. If it is 0, the
/// generators aren't called periodically.</param>
/// <param name="mainInputActivityClock">The clock for records that don't belong to a split.</param>
/// <param name="clock">The clock for the splits.</param>
/// <param name="taskIOMetricGroup">Tells the clocks of the splits when the task is back pressured.</param>
[Internal]
public class ProgressiveTimestampsAndWatermarks<T>(
    ITimestampAssigner<T> timestampAssigner,
    IWatermarkGeneratorSupplier<T> watermarksFactory,
    IMetricGroup metrics,
    IProcessingTimeService timeService,
    long periodicWatermarkIntervalMillis,
    IRelativeClock mainInputActivityClock,
    Clock clock,
    TaskIOMetricGroup taskIOMetricGroup) : ITimestampsAndWatermarks<T>
{
    private readonly ITimestampAssigner<T> _timestampAssigner = timestampAssigner;

    private readonly Clock _clock = clock;

    private readonly TaskIOMetricGroup _taskIOMetricGroup = taskIOMetricGroup;

    private SplitLocalOutputs? _currentPerSplitOutputs;

    private StreamingReaderOutput? _currentMainOutput;

    private IScheduledFuture? _periodicEmitHandle;

    // ------------------------------------------------------------------------

    public IReaderOutput<T> CreateMainOutput(
        IDataOutput<T> output, TimestampsAndWatermarks.IWatermarkUpdateListener watermarkCallback)
    {
        // At the moment, we assume only one output is ever created! This assumption is strict, currently,
        // because many of the classes in this implementation do not support re-assigning the underlying
        // output
        if (_currentMainOutput is not null)
        {
            throw new InvalidOperationException("already created a main output");
        }

        var idlenessManager = new IdlenessManager(new WatermarkToDataOutput(output, watermarkCallback));
        _currentPerSplitOutputs = new SplitLocalOutputs(
            this, output, idlenessManager.SplitLocalOutput, watermarkCallback);
        _currentMainOutput = new StreamingReaderOutput(
            output,
            idlenessManager.MainOutput,
            _timestampAssigner,
            CreateWatermarkGenerator(mainInputActivityClock),
            _currentPerSplitOutputs);
        return _currentMainOutput;
    }

    private IWatermarkGenerator<T> CreateWatermarkGenerator(IRelativeClock inputActivityClock) =>
        watermarksFactory.CreateWatermarkGenerator(
            new TimestampsAndWatermarksContext(metrics, inputActivityClock));

    public void StartPeriodicWatermarkEmits()
    {
        if (_periodicEmitHandle is not null)
        {
            throw new InvalidOperationException("periodic emitter already started");
        }

        // a value of zero means not activated
        if (periodicWatermarkIntervalMillis != 0)
        {
            _periodicEmitHandle = timeService.ScheduleWithFixedDelay(
                _ => EmitImmediateWatermark(),
                periodicWatermarkIntervalMillis,
                periodicWatermarkIntervalMillis);
        }
    }

    public void StopPeriodicWatermarkEmits()
    {
        _periodicEmitHandle?.Cancel();
        _periodicEmitHandle = null;
    }

    public void EmitImmediateWatermark()
    {
        _currentPerSplitOutputs?.EmitPeriodicWatermark();
        _currentMainOutput?.EmitPeriodicWatermark();
    }

    public void PauseOrResumeSplits(ICollection<string> splitsToPause, ICollection<string> splitsToResume) =>
        _currentPerSplitOutputs!.PauseOrResumeSplits(splitsToPause, splitsToResume);

    // ------------------------------------------------------------------------

    private sealed class StreamingReaderOutput(
        IDataOutput<T> output,
        IWatermarkOutput watermarkOutput,
        ITimestampAssigner<T> timestampAssigner,
        IWatermarkGenerator<T> watermarkGenerator,
        SplitLocalOutputs splitLocalOutputs)
        : SourceOutputWithWatermarks<T>(
            output, watermarkOutput, watermarkOutput, timestampAssigner, watermarkGenerator),
            IReaderOutput<T>
    {
        public ISourceOutput<T> CreateOutputForSplit(string splitId) =>
            splitLocalOutputs.CreateOutputForSplit(splitId);

        public void ReleaseOutputForSplit(string splitId) => splitLocalOutputs.ReleaseOutputForSplit(splitId);
    }

    // ------------------------------------------------------------------------

    /// <summary>A holder and factory for split-local <see cref="ISourceOutput{T}"/>s. The split-local outputs
    /// maintain local watermark generators with their own state, to facilitate per-split watermarking
    /// logic.</summary>
    private sealed class SplitLocalOutputs(
        ProgressiveTimestampsAndWatermarks<T> owner,
        IDataOutput<T> recordOutput,
        IWatermarkOutput watermarkOutput,
        TimestampsAndWatermarks.IWatermarkUpdateListener watermarkUpdateListener)
    {
        private readonly WatermarkOutputMultiplexer _watermarkMultiplexer = new(watermarkOutput);

        private readonly Dictionary<string, SourceOutputWithWatermarks<T>> _localOutputs = [];

        private readonly Dictionary<string, PausableRelativeClock> _inputActivityClocks = [];

        public ISourceOutput<T> CreateOutputForSplit(string splitId)
        {
            if (_localOutputs.TryGetValue(splitId, out SourceOutputWithWatermarks<T>? previous))
            {
                return previous;
            }

            PausableRelativeClock inputActivityClock = CreateInputActivityClock(splitId);
            _watermarkMultiplexer.RegisterNewOutput(
                splitId, new SplitWatermarkUpdateListener(splitId, watermarkUpdateListener));
            var localOutput = new SourceOutputWithWatermarks<T>(
                recordOutput,
                _watermarkMultiplexer.GetImmediateOutput(splitId),
                _watermarkMultiplexer.GetDeferredOutput(splitId),
                owner._timestampAssigner,
                owner.CreateWatermarkGenerator(inputActivityClock));
            _localOutputs.Add(splitId, localOutput);
            return localOutput;
        }

        private PausableRelativeClock CreateInputActivityClock(string splitId)
        {
            // Dedicated inputActivityClock for a particular split. It will be paused both in case of back
            // pressure and when split is paused due to watermark alignment.
            var inputActivityClock = new PausableRelativeClock(owner._clock);
            _inputActivityClocks.Add(splitId, inputActivityClock);
            owner._taskIOMetricGroup.RegisterBackPressureListener(inputActivityClock);
            return inputActivityClock;
        }

        public void ReleaseOutputForSplit(string splitId)
        {
            watermarkUpdateListener.SplitFinished(splitId);
            _localOutputs.Remove(splitId);
            _watermarkMultiplexer.UnregisterOutput(splitId);
            PausableRelativeClock inputActivityClock = _inputActivityClocks[splitId];
            _inputActivityClocks.Remove(splitId);
            owner._taskIOMetricGroup.UnregisterBackPressureListener(inputActivityClock);
        }

        public void EmitPeriodicWatermark()
        {
            // The call in the loop only records the next watermark candidate for each local output. The call
            // to OnPeriodicEmit() of the multiplexer actually merges the watermarks. That way, we save
            // inefficient repeated merging of (partially outdated) watermarks before all local generators
            // have emitted their candidates.
            foreach (SourceOutputWithWatermarks<T> output in _localOutputs.Values)
            {
                output.EmitPeriodicWatermark();
            }
            _watermarkMultiplexer.OnPeriodicEmit();
        }

        public void PauseOrResumeSplits(
            ICollection<string> splitsToPause, ICollection<string> splitsToResume)
        {
            foreach (string splitId in splitsToPause)
            {
                _inputActivityClocks[splitId].Pause();
            }
            foreach (string splitId in splitsToResume)
            {
                _inputActivityClocks[splitId].UnPause();
            }
        }
    }

    /// <summary>Tells the owner of the output which split has a new watermark or has become idle.</summary>
    private sealed class SplitWatermarkUpdateListener(
        string splitId, TimestampsAndWatermarks.IWatermarkUpdateListener listener)
        : WatermarkOutputMultiplexer.IWatermarkUpdateListener
    {
        public void OnWatermarkUpdate(long watermark) =>
            listener.UpdateCurrentSplitWatermark(splitId, watermark);

        public void OnIdleUpdate(bool idle) => listener.UpdateCurrentSplitIdle(splitId, idle);
    }

    /// <summary>
    /// A helper class for managing idleness status of the underlying output.
    ///
    /// <para>This class tracks the idleness status of main and split-local output, and only marks the
    /// underlying output as idle if both main and per-split output are idle.</para>
    ///
    /// <para>The reason of adding this manager is that the implementation of source reader might only use one
    /// of main or split-local output for emitting records and watermarks, and we could avoid watermark
    /// generator on the vacant output keep marking the underlying output as idle.</para>
    /// </summary>
    private sealed class IdlenessManager
    {
        private readonly IWatermarkOutput _underlyingOutput;

        public IdlenessManager(IWatermarkOutput underlyingOutput)
        {
            _underlyingOutput = underlyingOutput;
            SplitLocalOutput = new IdlenessAwareWatermarkOutput(this);
            MainOutput = new IdlenessAwareWatermarkOutput(this);
        }

        public IdlenessAwareWatermarkOutput SplitLocalOutput { get; }

        public IdlenessAwareWatermarkOutput MainOutput { get; }

        private void MaybeMarkUnderlyingOutputAsIdle()
        {
            if (SplitLocalOutput.IsIdle && MainOutput.IsIdle)
            {
                _underlyingOutput.MarkIdle();
            }
        }

        public sealed class IdlenessAwareWatermarkOutput(IdlenessManager manager) : IWatermarkOutput
        {
            public bool IsIdle { get; private set; } = true;

            public void EmitWatermark(Watermark watermark)
            {
                manager._underlyingOutput.EmitWatermark(watermark);
                IsIdle = false;
            }

            public void MarkIdle()
            {
                IsIdle = true;
                manager.MaybeMarkUnderlyingOutputAsIdle();
            }

            public void MarkActive()
            {
                IsIdle = false;
                manager._underlyingOutput.MarkActive();
            }
        }
    }
}
