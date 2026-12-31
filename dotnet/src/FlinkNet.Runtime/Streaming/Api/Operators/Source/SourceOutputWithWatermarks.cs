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
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;

namespace FlinkNet.Streaming.Api.Operators.Source;

/// <summary>
/// Implementation of the SourceOutput. The records emitted to this output are pushed into a given
/// <see cref="IDataOutput{T}"/>. The watermarks are pushed into the same output, or into a separate
/// <see cref="IWatermarkOutput"/>, if one is provided.
///
/// <para>This output does not implement automatic periodic watermark emission. The method
/// <see cref="EmitPeriodicWatermark"/> needs to be called periodically.</para>
///
/// <para>The methods <see cref="Collect(T)"/> and <see cref="Collect(T, long)"/> are highly
/// performance-critical (part of the hot loop).</para>
/// </summary>
/// <typeparam name="T">The type of emitted records.</typeparam>
/// <param name="recordsOutput">Gets the records.</param>
/// <param name="onEventWatermarkOutput">Gets the watermarks that the generator emits for a record, and those
/// that the source emits itself.</param>
/// <param name="periodicWatermarkOutput">Gets the watermarks that the generator emits when it is called
/// periodically.</param>
/// <param name="timestampAssigner">Assigns timestamps to the records.</param>
/// <param name="watermarkGenerator">Generates the watermarks.</param>
[Internal]
public class SourceOutputWithWatermarks<T>(
    IDataOutput<T> recordsOutput,
    IWatermarkOutput onEventWatermarkOutput,
    IWatermarkOutput periodicWatermarkOutput,
    ITimestampAssigner<T> timestampAssigner,
    IWatermarkGenerator<T> watermarkGenerator) : ISourceOutput<T>
{
    private readonly StreamRecord<T> _reusingRecord = new(default!);

    // ------------------------------------------------------------------------
    // SourceOutput Methods
    // ------------------------------------------------------------------------

    public void Collect(T record) => Collect(record, TimestampAssigner.NoTimestamp);

    public void Collect(T record, long timestamp)
    {
        try
        {
            long assignedTimestamp = timestampAssigner.ExtractTimestamp(record, timestamp);

            // IMPORTANT: The event must be emitted before the watermark generator is called.
            recordsOutput.EmitRecord(_reusingRecord.Replace(record, assignedTimestamp));
            watermarkGenerator.OnEvent(record, assignedTimestamp, onEventWatermarkOutput);
        }
        catch (Exception e) when (ExceptionInChainedOperatorException.ShouldWrap(e))
        {
            throw new ExceptionInChainedOperatorException(e);
        }
    }

    // ------------------------------------------------------------------------
    // WatermarkOutput Methods
    //
    // The watermarks from EmitWatermark(Watermark) go to the same output as the watermarks from the
    // OnEvent(...) calls of the generator in the Collect(...) methods.
    // ------------------------------------------------------------------------

    public void EmitWatermark(Watermark watermark) => onEventWatermarkOutput.EmitWatermark(watermark);

    public void MarkIdle() => onEventWatermarkOutput.MarkIdle();

    public void MarkActive() => onEventWatermarkOutput.MarkActive();

    public void EmitPeriodicWatermark() => watermarkGenerator.OnPeriodicEmit(periodicWatermarkOutput);
}
