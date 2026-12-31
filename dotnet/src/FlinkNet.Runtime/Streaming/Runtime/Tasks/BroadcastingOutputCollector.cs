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

using FlinkNet.Metrics;
using FlinkNet.Runtime.Event;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Metrics;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// Sends the elements of an operator to several outputs.
///
/// <para>PORT NOTE: <c>CopyingBroadcastingOutputCollector</c> is a subclass in Java.</para>
/// </summary>
/// <param name="outputs">The outputs, of which there may also be none.</param>
/// <param name="numRecordsOutForTask">Counts the records that are sent to other tasks.</param>
/// <param name="copyRecords">Whether each output gets its own <see cref="StreamRecord{T}"/> with the same
/// value. This is needed if the outputs pass it to the next operator without copying it, since operators can
/// change a record.</param>
/// <typeparam name="T">The type of the records in the main output.</typeparam>
internal sealed class BroadcastingOutputCollector<T>(
    IOutputWithChainingCheck<StreamRecord<T>>[] outputs, ICounter numRecordsOutForTask, bool copyRecords)
    : IWatermarkGaugeExposingOutput<StreamRecord<T>>
{
    private readonly Random _random = new();

    private readonly WatermarkGauge _watermarkGauge = new();

    public IGauge<long> WatermarkGauge => _watermarkGauge;

    public void EmitWatermark(Watermark mark)
    {
        _watermarkGauge.SetCurrentWatermark(mark.Timestamp);
        foreach (IOutputWithChainingCheck<StreamRecord<T>> output in outputs)
        {
            output.EmitWatermark(mark);
        }
    }

    public void EmitWatermarkStatus(WatermarkStatus watermarkStatus)
    {
        foreach (IOutputWithChainingCheck<StreamRecord<T>> output in outputs)
        {
            output.EmitWatermarkStatus(watermarkStatus);
        }
    }

    public void EmitLatencyMarker(LatencyMarker latencyMarker)
    {
        if (outputs.Length > 0)
        {
            // randomly select an output
            outputs[_random.Next(outputs.Length)].EmitLatencyMarker(latencyMarker);
        }
    }

    public void Collect(StreamRecord<T> record)
    {
        bool emitted = false;
        for (int i = 0; i < outputs.Length; i++)
        {
            emitted |= outputs[i].CollectAndCheckIfChained(NeedsCopy(i) ? record.Copy(record.Value) : record);
        }

        if (emitted)
        {
            numRecordsOutForTask.Inc();
        }
    }

    public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record)
    {
        bool emitted = false;
        for (int i = 0; i < outputs.Length; i++)
        {
            emitted |= outputs[i].CollectAndCheckIfChained(
                outputTag, NeedsCopy(i) ? record.Copy(record.Value) : record);
        }

        if (emitted)
        {
            numRecordsOutForTask.Inc();
        }
    }

    /// <summary>The last output can get the record itself, since no one uses it after that.</summary>
    private bool NeedsCopy(int outputIndex) => copyRecords && outputIndex < outputs.Length - 1;

    public void Close()
    {
        foreach (IOutputWithChainingCheck<StreamRecord<T>> output in outputs)
        {
            output.Close();
        }
    }

    public void EmitRecordAttributes(RecordAttributes recordAttributes)
    {
        foreach (IOutputWithChainingCheck<StreamRecord<T>> output in outputs)
        {
            output.EmitRecordAttributes(recordAttributes);
        }
    }

    public void EmitWatermark(WatermarkEvent watermark)
    {
        foreach (IOutputWithChainingCheck<StreamRecord<T>> output in outputs)
        {
            output.EmitWatermark(watermark);
        }
    }
}
