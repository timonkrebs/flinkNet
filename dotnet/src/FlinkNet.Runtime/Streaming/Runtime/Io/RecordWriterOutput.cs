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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Metrics;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>
/// The part of a <see cref="RecordWriterOutput{TOut}"/> that does not depend on the type of the elements.
///
/// <para>PORT NOTE: stands in for Java's <c>RecordWriterOutput&lt;?&gt;</c>.</para>
/// </summary>
[Internal]
public abstract class RecordWriterOutput : IOutput
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(RecordWriterOutput));

    private readonly RecordWriter<SerializationDelegate<StreamElement>> _recordWriter;

    private readonly SerializationDelegate<StreamElement> _serializationDelegate;

    private readonly bool _supportsUnalignedCheckpoints;

    private readonly WatermarkGauge _watermarkGauge = new();

    private WatermarkStatus _announcedStatus = WatermarkStatus.Active;

    private protected RecordWriterOutput(
        RecordWriter<SerializationDelegate<StreamElement>> recordWriter,
        TypeSerializer<StreamElement> elementSerializer,
        OutputTag? outputTag,
        bool supportsUnalignedCheckpoints)
    {
        ArgumentNullException.ThrowIfNull(recordWriter);
        _recordWriter = recordWriter;
        _serializationDelegate = new SerializationDelegate<StreamElement>(elementSerializer);
        OutputTag = outputTag;
        _supportsUnalignedCheckpoints = supportsUnalignedCheckpoints;
    }

    /// <summary>The side output whose records are sent, or null for the main output.</summary>
    protected OutputTag? OutputTag { get; }

    public IGauge<long> WatermarkGauge => _watermarkGauge;

    /// <summary>Counts the sent records.</summary>
    public ICounter NumRecordsOut { protected get; set; } = new SimpleCounter();

    public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record)
    {
        if (CollectAndCheckIfChained(outputTag, record))
        {
            NumRecordsOut.Inc();
        }
    }

    public bool CollectAndCheckIfChained<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record)
    {
        if (!OutputTag.IsResponsibleFor(OutputTag, outputTag))
        {
            // we are not responsible for emitting to the side-output specified by this OutputTag.
            return false;
        }

        if (OutputTag is not OutputTag<TSide>)
        {
            throw ExceptionInChainedOperatorException.WrongTypeOfSideOutput<TSide>(OutputTag!);
        }

        PushToRecordWriter(record);
        return true;
    }

    private protected void PushToRecordWriter(StreamRecord record)
    {
        _serializationDelegate.Instance = record;
        _recordWriter.Emit(_serializationDelegate);
    }

    private void Broadcast(StreamElement element)
    {
        _serializationDelegate.Instance = element;
        _recordWriter.BroadcastEmit(_serializationDelegate);
    }

    public void EmitWatermark(Watermark mark)
    {
        if (_announcedStatus.IsIdle)
        {
            return;
        }

        _watermarkGauge.SetCurrentWatermark(mark.Timestamp);

        if (_recordWriter.IsSubpartitionDerivable)
        {
            Broadcast(mark);
        }
        else
        {
            for (int i = 0; i < _recordWriter.NumberOfSubpartitions; i++)
            {
                _serializationDelegate.Instance = new InternalWatermark(mark.Timestamp, i);
                _recordWriter.Emit(_serializationDelegate, i);
            }
        }
    }

    public void EmitWatermarkStatus(WatermarkStatus watermarkStatus)
    {
        if (!_announcedStatus.Equals(watermarkStatus))
        {
            _announcedStatus = watermarkStatus;
            Broadcast(watermarkStatus);
        }
    }

    public void EmitLatencyMarker(LatencyMarker latencyMarker)
    {
        _serializationDelegate.Instance = latencyMarker;
        _recordWriter.RandomEmit(_serializationDelegate);
    }

    public void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent)
    {
        if (@event is CheckpointBarrier barrier && !_supportsUnalignedCheckpoints)
        {
            @event = barrier.WithOptions(barrier.CheckpointOptions.WithUnalignedUnsupported());
            isPriorityEvent = false;
        }

        _recordWriter.BroadcastEvent(@event, isPriorityEvent);
    }

    public void AlignedBarrierTimeout(long checkpointId) => _recordWriter.AlignedBarrierTimeout(checkpointId);

    public void AbortCheckpoint(long checkpointId, CheckpointException cause) =>
        _recordWriter.AbortCheckpoint(checkpointId, cause);

    public void Flush() => _recordWriter.FlushAll();

    public void Close() => _recordWriter.Dispose();

    public void EmitRecordAttributes(RecordAttributes recordAttributes)
    {
        if (CanBroadcast(recordAttributes))
        {
            Broadcast(recordAttributes);
        }
    }

    public void EmitWatermark(WatermarkEvent watermark)
    {
        if (CanBroadcast(watermark))
        {
            _recordWriter.BroadcastEvent(watermark, false);
        }
    }

    private bool CanBroadcast(object element)
    {
        if (!_recordWriter.IsSubpartitionDerivable)
        {
            Log.LogWarning(
                "{Element} will be ignored, because its correctness cannot be guaranteed when the "
                    + "subpartition information is not derivable.",
                element);
            return false;
        }

        return true;
    }
}

/// <summary>Implementation of <see cref="IOutput{T}"/> that sends data using a
/// <see cref="RecordWriter{T}"/>.</summary>
/// <param name="recordWriter">Sends the elements.</param>
/// <param name="elementSerializer">Serializes the elements. Its type of records is that of the side output if
/// there is an <paramref name="outputTag"/>, otherwise <typeparamref name="TOut"/>.</param>
/// <param name="outputTag">The side output whose records are sent, or null for the main output.</param>
/// <param name="supportsUnalignedCheckpoints">Whether a barrier may overtake records.</param>
/// <typeparam name="TOut">The type of the elements in the main output of the operator.</typeparam>
[Internal]
public sealed class RecordWriterOutput<TOut>(
    RecordWriter<SerializationDelegate<StreamElement>> recordWriter,
    TypeSerializer<StreamElement> elementSerializer,
    OutputTag? outputTag,
    bool supportsUnalignedCheckpoints)
    : RecordWriterOutput(recordWriter, elementSerializer, outputTag, supportsUnalignedCheckpoints),
        IOutputWithChainingCheck<StreamRecord<TOut>>
{
    public void Collect(StreamRecord<TOut> record)
    {
        if (CollectAndCheckIfChained(record))
        {
            NumRecordsOut.Inc();
        }
    }

    public bool CollectAndCheckIfChained(StreamRecord<TOut> record)
    {
        if (OutputTag is not null)
        {
            // we are not responsible for emitting to the main output.
            return false;
        }

        PushToRecordWriter(record);
        return true;
    }
}
