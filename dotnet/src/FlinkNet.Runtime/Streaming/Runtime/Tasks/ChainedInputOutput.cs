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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Event;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.Metrics;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// Passes the elements of an operator directly to the next operator in the chain. This is the common part of
/// <see cref="ChainingOutput{T}"/> and <see cref="ChainingSideOutput{TOut, TSide}"/>.
///
/// <para>PORT NOTE: Java has a subclass <c>CopyingChainingOutput</c> for operators that must not get the
/// objects of the previous one. The port copies them if there is a serializer.</para>
/// </summary>
/// <typeparam name="TIn">The type of the records that the next operator reads.</typeparam>
internal abstract class ChainedInputOutput<TIn>
{
    private readonly IInput<TIn> _input;

    private readonly TypeSerializer<TIn>? _serializer;

    private readonly ICounter _numRecordsOut;

    private readonly ICounter _numRecordsIn;

    private readonly Action<StreamRecord<TIn>> _recordProcessor;

    private readonly WatermarkGauge _watermarkGauge = new();

    private WatermarkStatus _announcedStatus = WatermarkStatus.Active;

    /// <param name="input">The next operator.</param>
    /// <param name="serializer">Copies the values for the next operator, or null if it gets the same
    /// objects.</param>
    /// <param name="prevNumRecordsOut">Counts the records that the previous operator has sent, or null if
    /// they are already counted somewhere else.</param>
    /// <param name="curOperatorMetricGroup">The metrics of the next operator.</param>
    private protected ChainedInputOutput(
        IInput<TIn> input,
        TypeSerializer<TIn>? serializer,
        ICounter? prevNumRecordsOut,
        IOperatorMetricGroup curOperatorMetricGroup)
    {
        _input = input;
        _serializer = serializer;

        // Uses a dummy counter here to avoid checking the existence of numRecordsOut on the per-record path.
        _numRecordsOut = prevNumRecordsOut ?? new SimpleCounter();
        _numRecordsIn = curOperatorMetricGroup.IOMetricGroup.NumRecordsInCounter;
        _recordProcessor = RecordProcessorUtils.GetRecordProcessor(input);
    }

    public IGauge<long> WatermarkGauge => _watermarkGauge;

    private protected void PushToOperator(StreamRecord<TIn> record)
    {
        try
        {
            _numRecordsOut.Inc();
            _numRecordsIn.Inc();
            _recordProcessor(
                _serializer is null ? record : record.Copy(_serializer.Copy(record.Value)));
        }
        catch (Exception e) when (ExceptionInChainedOperatorException.ShouldWrap(e))
        {
            throw new ExceptionInChainedOperatorException(e);
        }
    }

    public void EmitWatermark(Watermark mark)
    {
        if (_announcedStatus.IsIdle)
        {
            return;
        }

        try
        {
            _watermarkGauge.SetCurrentWatermark(mark.Timestamp);
            _input.ProcessWatermark(mark);
        }
        catch (Exception e) when (ExceptionInChainedOperatorException.ShouldWrap(e))
        {
            throw new ExceptionInChainedOperatorException(e);
        }
    }

    public void EmitLatencyMarker(LatencyMarker latencyMarker)
    {
        try
        {
            _input.ProcessLatencyMarker(latencyMarker);
        }
        catch (Exception e) when (ExceptionInChainedOperatorException.ShouldWrap(e))
        {
            throw new ExceptionInChainedOperatorException(e);
        }
    }

    public void EmitWatermarkStatus(WatermarkStatus watermarkStatus)
    {
        if (_announcedStatus.Equals(watermarkStatus))
        {
            return;
        }

        _announcedStatus = watermarkStatus;
        try
        {
            _input.ProcessWatermarkStatus(watermarkStatus);
        }
        catch (Exception e) when (ExceptionInChainedOperatorException.ShouldWrap(e))
        {
            throw new ExceptionInChainedOperatorException(e);
        }
    }

    public void EmitRecordAttributes(RecordAttributes recordAttributes)
    {
        try
        {
            _input.ProcessRecordAttributes(recordAttributes);
        }
        catch (Exception e) when (ExceptionInChainedOperatorException.ShouldWrap(e))
        {
            throw new ExceptionInChainedOperatorException(e);
        }
    }

    public void EmitWatermark(WatermarkEvent watermark)
    {
        try
        {
            _input.ProcessWatermark(watermark);
        }
        catch (Exception e) when (ExceptionInChainedOperatorException.ShouldWrap(e))
        {
            throw new ExceptionInChainedOperatorException(e);
        }
    }

    /// <summary>Nothing is owned by the output and should be closed, see FLINK-20888.</summary>
    public void Close()
    {
    }
}
