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
using FlinkNet.Runtime.Event;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>Changes the output of an <see cref="AbstractStreamOperator{TOut}"/>, in which Java nests this
/// interface.</summary>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
[Experimental]
public interface IOutputAdjustment<TOut>
{
    /// <summary>Returns the output that the operator uses instead of the given one.</summary>
    IOutput<StreamRecord<TOut>> Apply(IOutput<StreamRecord<TOut>> output);
}

/// <summary>The static methods of Java's <c>OutputAdjustment</c>.</summary>
[Experimental]
public static class OutputAdjustment
{
    public static IOutputAdjustment<TOut> NoAdjustment<TOut>() => new NoOutputAdjustment<TOut>();

    /// <summary>Lets the operator send its watermarks with a delay.</summary>
    /// <param name="delay">How much smaller the sent watermarks are, in milliseconds.</param>
    /// <exception cref="ArgumentException">If the delay isn't positive.</exception>
    public static IOutputAdjustment<TOut> DelayedWatermarkOutput<TOut>(long delay) =>
        new DelayedOutputAdjustment<TOut>(delay);

    private sealed class NoOutputAdjustment<TOut> : IOutputAdjustment<TOut>
    {
        public IOutput<StreamRecord<TOut>> Apply(IOutput<StreamRecord<TOut>> output) => output;
    }

    /// <summary>Lets the operator send its watermarks with a delay.</summary>
    /// <typeparam name="TOut">The output type of the operator.</typeparam>
    [Experimental]
    public class DelayedOutputAdjustment<TOut> : IOutputAdjustment<TOut>
    {
        private readonly long _watermarkDelay;

        public DelayedOutputAdjustment(long watermarkDelay)
        {
            if (watermarkDelay <= 0)
            {
                throw new ArgumentException(
                    "The watermark delay should be positive.", nameof(watermarkDelay));
            }

            _watermarkDelay = watermarkDelay;
        }

        public IOutput<StreamRecord<TOut>> Apply(IOutput<StreamRecord<TOut>> output) =>
            new DelayedOutput<TOut>(output, _watermarkDelay);
    }

    private sealed class DelayedOutput<TOut>(IOutput<StreamRecord<TOut>> output, long watermarkDelay)
        : IOutput<StreamRecord<TOut>>
    {
        public void Collect(StreamRecord<TOut> record) => output.Collect(record);

        public void Close() => output.Close();

        public void EmitWatermark(Watermark mark) =>
            output.EmitWatermark(new Watermark(mark.Timestamp - watermarkDelay));

        public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) =>
            output.EmitWatermarkStatus(watermarkStatus);

        public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record) =>
            output.Collect(outputTag, record);

        public void EmitLatencyMarker(LatencyMarker latencyMarker) => output.EmitLatencyMarker(latencyMarker);

        public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
            output.EmitRecordAttributes(recordAttributes);

        public void EmitWatermark(WatermarkEvent watermark) => output.EmitWatermark(watermark);
    }
}
