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

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// The interface provided by the Flink runtime to the <see cref="ISourceReader{T, TSplit}"/> to emit records,
/// and optionally watermarks, to downstream operators for message processing.
///
/// <para>The <see cref="IReaderOutput{T}"/> is an <see cref="ISourceOutput{T}"/> and can be used directly to
/// emit the stream of events from the source. This is recommended for sources where the source reader
/// processes only a single split, or where NO split-specific characteristics are required (like per-split
/// watermarks and idleness, split-specific event-time skew handling, etc.). As a special case, this is true
/// for sources that only support bounded/batch data processing.</para>
///
/// <para>For most streaming sources, the source reader should use split-specific outputs, to allow the
/// processing logic to run per-split watermark generators, idleness detection, etc. To create a
/// split-specific output use the <see cref="CreateOutputForSplit"/> method, using the ID of the source split.
/// Make sure to release the output again once the source has finished processing that split.</para>
/// </summary>
/// <typeparam name="T">The type of the emitted records.</typeparam>
[Public]
public interface IReaderOutput<in T> : ISourceOutput<T>
{
    /// <summary>
    /// Creates an <see cref="ISourceOutput{T}"/> for a specific source split. Use these outputs if you want
    /// to run split-local logic, like watermark generation.
    ///
    /// <para>If a split-local output was already created for this split ID, the method will return that
    /// instance, so that only one split-local output exists per split ID.</para>
    ///
    /// <para><b>IMPORTANT:</b> After the split has been finished, it is crucial to release the created output
    /// again (<see cref="ReleaseOutputForSplit"/>). Otherwise it will continue to contribute to the watermark
    /// generation like a perpetually stalling source split, and may hold back the watermark
    /// indefinitely.</para>
    /// </summary>
    ISourceOutput<T> CreateOutputForSplit(string splitId);

    /// <summary>Releases the output created for the split with the given ID
    /// (<see cref="CreateOutputForSplit"/>).</summary>
    void ReleaseOutputForSplit(string splitId);
}
