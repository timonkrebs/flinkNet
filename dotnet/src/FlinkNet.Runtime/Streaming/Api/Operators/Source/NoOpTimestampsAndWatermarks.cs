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
/// An implementation of <see cref="ITimestampsAndWatermarks{T}"/> where all watermarking/event-time
/// operations are no-ops. This should be used in execution contexts where no watermarks are needed, for
/// example in BATCH execution mode.
/// </summary>
/// <typeparam name="T">The type of the emitted records.</typeparam>
/// <param name="timestamps">Assigns timestamps to the records.</param>
[Internal]
public class NoOpTimestampsAndWatermarks<T>(ITimestampAssigner<T> timestamps) : ITimestampsAndWatermarks<T>
{
    public IReaderOutput<T> CreateMainOutput(
        IDataOutput<T> output, TimestampsAndWatermarks.IWatermarkUpdateListener watermarkCallback) =>
        new TimestampsOnlyOutput(output, timestamps);

    public void StartPeriodicWatermarkEmits()
    {
        // no periodic watermarks
    }

    public void StopPeriodicWatermarkEmits()
    {
        // no periodic watermarks
    }

    public void EmitImmediateWatermark()
    {
        // do nothing
    }

    public void PauseOrResumeSplits(ICollection<string> splitsToPause, ICollection<string> splitsToResume)
    {
    }

    // ------------------------------------------------------------------------

    /// <summary>A simple implementation of <see cref="ISourceOutput{T}"/> and <see cref="IReaderOutput{T}"/>
    /// that extracts timestamps but has no watermarking logic. Because only watermarking logic has state per
    /// Source Split, the same instance gets shared across all Source Splits.</summary>
    private sealed class TimestampsOnlyOutput(IDataOutput<T> output, ITimestampAssigner<T> timestampAssigner)
        : IReaderOutput<T>
    {
        private readonly StreamRecord<T> _reusingRecord = new(default!);

        public void Collect(T record) => Collect(record, TimestampAssigner.NoTimestamp);

        public void Collect(T record, long timestamp)
        {
            try
            {
                output.EmitRecord(
                    _reusingRecord.Replace(record, timestampAssigner.ExtractTimestamp(record, timestamp)));
            }
            catch (Exception e) when (ExceptionInChainedOperatorException.ShouldWrap(e))
            {
                throw new ExceptionInChainedOperatorException(e);
            }
        }

        public void EmitWatermark(Watermark watermark)
        {
            // do nothing, this does not forward any watermarks manually emitted by the source directly
        }

        public void MarkIdle()
        {
            // do nothing, because without watermarks there is no idleness
        }

        public void MarkActive()
        {
            // do nothing, it was never idle
        }

        public ISourceOutput<T> CreateOutputForSplit(string splitId) =>
            // we don't need per-partition instances, because we do not generate watermarks
            this;

        public void ReleaseOutputForSplit(string splitId)
        {
            // nothing to release, because we do not create per-partition instances
        }
    }
}
