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

using FlinkNet.Api.Common.EventTime;
using FlinkNet.Metrics;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Operators.Util;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Util.Clocks;
using IProcessingTimeCallback = FlinkNet.Api.Common.Operators.IProcessingTimeService.IProcessingTimeCallback;
using StreamWatermark = FlinkNet.Streaming.Api.Watermarks.Watermark;
using Watermark = FlinkNet.Api.Common.EventTime.Watermark;

namespace FlinkNet.Streaming.Runtime.Operators;

/// <summary>
/// A stream operator that may do one or both of the following: extract timestamps from events and generate
/// watermarks.
///
/// <para>These two responsibilities run in the same operator rather than in two different ones, because the
/// implementation of the timestamp assigner and the watermark generator is frequently in the same class (and
/// should be run in the same instance), even though the separate interfaces support the use of different
/// classes.</para>
/// </summary>
/// <typeparam name="T">The type of the input elements</typeparam>
public class TimestampsAndWatermarksOperator<T>
    : AbstractStreamOperator<T>, IOneInputStreamOperator<T, T>, IProcessingTimeCallback
{
    private readonly IWatermarkStrategy<T> _watermarkStrategy;

    /// <summary>Whether to emit intermediate watermarks or only one final watermark at the end of
    /// input.</summary>
    private readonly bool _emitProgressiveWatermarks;

    /// <summary>The timestamp assigner.</summary>
    [NonSerialized]
    private ITimestampAssigner<T> _timestampAssigner = null!;

    /// <summary>The watermark generator, initialized during runtime.</summary>
    [NonSerialized]
    private IWatermarkGenerator<T> _watermarkGenerator = null!;

    /// <summary>The watermark output gateway, initialized during runtime.</summary>
    [NonSerialized]
    private IWatermarkOutput _wmOutput = null!;

    /// <summary>The interval (in milliseconds) for periodic watermark probes. Initialized during
    /// runtime.</summary>
    [NonSerialized]
    private long _watermarkInterval;

    /// <summary><see cref="PausableRelativeClock"/> that will be paused in case of backpressure.</summary>
    [NonSerialized]
    private PausableRelativeClock? _inputActivityClock;

    public TimestampsAndWatermarksOperator(
        StreamOperatorParameters<T>? parameters,
        IWatermarkStrategy<T> watermarkStrategy,
        bool emitProgressiveWatermarks)
        : base(parameters)
    {
        ArgumentNullException.ThrowIfNull(watermarkStrategy);
        _watermarkStrategy = watermarkStrategy;
        _emitProgressiveWatermarks = emitProgressiveWatermarks;
    }

    public override void Open()
    {
        base.Open();
        _inputActivityClock = new PausableRelativeClock(ProcessingTimeService.Clock);
        ContainingTask.Environment.MetricGroup.IOMetricGroup
            .RegisterBackPressureListener(_inputActivityClock);

        var context = new Context(MetricGroup, _inputActivityClock);
        _timestampAssigner = _watermarkStrategy.CreateTimestampAssigner(context);
        _watermarkGenerator = _emitProgressiveWatermarks
            ? _watermarkStrategy.CreateWatermarkGenerator(context)
            : new NoWatermarksGenerator<T>();

        _wmOutput = new TimestampsAndWatermarksOperator.WatermarkEmitter(Output);

        _watermarkInterval = ExecutionConfig.AutoWatermarkInterval;
        if (_watermarkInterval > 0 && _emitProgressiveWatermarks)
        {
            long now = ProcessingTimeService.GetCurrentProcessingTime();
            ProcessingTimeService.RegisterTimer(now + _watermarkInterval, this);
        }
    }

    public override void Close()
    {
        if (_inputActivityClock is not null)
        {
            ContainingTask.Environment.MetricGroup.IOMetricGroup
                .UnregisterBackPressureListener(_inputActivityClock);
        }

        base.Close();
    }

    public void ProcessElement(StreamRecord<T> element)
    {
        T @event = element.Value;
        long newTimestamp = _timestampAssigner.ExtractTimestamp(@event, element.Timestamp);

        element.SetTimestamp(newTimestamp);
        Output.Collect(element);
        _watermarkGenerator.OnEvent(@event, newTimestamp, _wmOutput);
    }

    public void OnProcessingTime(long time)
    {
        _watermarkGenerator.OnPeriodicEmit(_wmOutput);

        long now = ProcessingTimeService.GetCurrentProcessingTime();
        ProcessingTimeService.RegisterTimer(now + _watermarkInterval, this);
    }

    /// <summary>Override the base implementation to completely ignore watermarks propagated from upstream,
    /// except for the "end of time" watermark.</summary>
    /// <inheritdoc/>
    public override void ProcessWatermark(StreamWatermark mark)
    {
        // if we receive a long.MaxValue watermark we forward it since it is used
        // to signal the end of input and to not block watermark progress downstream
        if (mark.Timestamp == long.MaxValue)
        {
            _wmOutput.EmitWatermark(Watermark.MaxWatermark);
        }
    }

    /// <summary>Override the base implementation to completely ignore statuses propagated from
    /// upstream.</summary>
    /// <inheritdoc/>
    public override void ProcessWatermarkStatus(WatermarkStatus watermarkStatus)
    {
    }

    public override void Finish()
    {
        base.Finish();
        _watermarkGenerator.OnPeriodicEmit(_wmOutput);
    }

    // ------------------------------------------------------------------------

    /// <summary>What the watermark strategy gets to create its parts.</summary>
    private sealed class Context(IMetricGroup metricGroup, IRelativeClock inputActivityClock)
        : TimestampAssignerSupplier.IContext, WatermarkGeneratorSupplier.IContext
    {
        public IMetricGroup GetMetricGroup() => metricGroup;

        public IRelativeClock GetInputActivityClock() => inputActivityClock;
    }
}

/// <summary>The nested class of Java's <c>TimestampsAndWatermarksOperator</c>, which doesn't depend on the
/// type of the operator.</summary>
public static class TimestampsAndWatermarksOperator
{
    /// <summary>Implementation of the <see cref="IWatermarkOutput"/>, based on the components that are
    /// available inside a stream operator.</summary>
    /// <param name="output">The output of the operator.</param>
    public sealed class WatermarkEmitter(IOutput output) : IWatermarkOutput
    {
        private long _currentWatermark = long.MinValue;

        private bool _idle;

        public void EmitWatermark(Watermark watermark)
        {
            long ts = watermark.Timestamp;

            if (ts <= _currentWatermark)
            {
                return;
            }

            _currentWatermark = ts;

            MarkActive();

            output.EmitWatermark(new StreamWatermark(ts));
        }

        public void MarkIdle()
        {
            if (!_idle)
            {
                _idle = true;
                output.EmitWatermarkStatus(WatermarkStatus.Idle);
            }
        }

        public void MarkActive()
        {
            if (_idle)
            {
                _idle = false;
                output.EmitWatermarkStatus(WatermarkStatus.Active);
            }
        }
    }
}
