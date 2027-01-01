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

using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>A fake <see cref="IInput{TIn}"/> for finished on restore tasks.</summary>
/// <param name="streamOutputs">The outputs of the task.</param>
/// <param name="inputCount">The number of inputs that send their last watermark.</param>
/// <typeparam name="TIn">The type of the elements that arrive on this input.</typeparam>
public class FinishedOnRestoreInput<TIn>(IReadOnlyList<RecordWriterOutput> streamOutputs, int inputCount)
    : IInput<TIn>
{
    private int _watermarksSeen;

    public void ProcessElement(StreamRecord<TIn> element) => throw UnexpectedElement(element);

    public void ProcessWatermark(Watermark mark)
    {
        if (mark.Timestamp != Watermark.MaxWatermark.Timestamp)
        {
            throw new InvalidOperationException(
                $"We should not receive any watermarks [{mark}] other than the MaxWatermark if finished on "
                    + "restore");
        }

        if (++_watermarksSeen == inputCount)
        {
            foreach (RecordWriterOutput streamOutput in streamOutputs)
            {
                streamOutput.EmitWatermark(mark);
            }
        }
    }

    public void ProcessWatermarkStatus(WatermarkStatus watermarkStatus) =>
        throw UnexpectedElement(watermarkStatus);

    public void ProcessLatencyMarker(LatencyMarker latencyMarker) => throw UnexpectedElement(latencyMarker);

    public void SetKeyContextElement(StreamRecord<TIn> record) => throw UnexpectedElement(record);

    private static InvalidOperationException UnexpectedElement(StreamElement element) =>
        new($"We should not receive any elements [{element}] if finished on restore");
}
