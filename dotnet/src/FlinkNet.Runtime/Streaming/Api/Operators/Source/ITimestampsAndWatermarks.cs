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

namespace FlinkNet.Streaming.Api.Operators.Source;

/// <summary>
/// Basic interface for the timestamp extraction and watermark generation logic for the
/// <see cref="ISourceReader{T, TSplit}"/>.
///
/// <para>Implementations of this class may or may not actually perform certain tasks, like watermark
/// generation. For example, the batch-oriented implementation typically skips all watermark generation
/// logic.</para>
/// </summary>
/// <typeparam name="T">The type of the emitted records.</typeparam>
[Internal]
public interface ITimestampsAndWatermarks<T>
{
    /// <summary>Creates the ReaderOutput for the source reader, than internally runs the timestamp extraction
    /// and watermark generation.</summary>
    IReaderOutput<T> CreateMainOutput(
        IDataOutput<T> output, TimestampsAndWatermarks.IWatermarkUpdateListener watermarkCallback);

    /// <summary>
    /// Starts emitting periodic watermarks, if this implementation produces watermarks, and if periodic
    /// watermarks are configured.
    ///
    /// <para>Periodic watermarks are produced by periodically calling the
    /// <see cref="IWatermarkGenerator{T}.OnPeriodicEmit"/> method of the underlying Watermark
    /// Generators.</para>
    /// </summary>
    void StartPeriodicWatermarkEmits();

    /// <summary>Stops emitting periodic watermarks.</summary>
    void StopPeriodicWatermarkEmits();

    /// <summary>Emit a watermark immediately.</summary>
    void EmitImmediateWatermark();

    void PauseOrResumeSplits(ICollection<string> splitsToPause, ICollection<string> splitsToResume);
}
