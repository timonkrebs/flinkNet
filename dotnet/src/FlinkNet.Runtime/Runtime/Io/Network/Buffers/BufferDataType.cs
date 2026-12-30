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

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>
/// Used to identify the type of data contained in the <see cref="IBuffer"/> so that we can get the
/// information without deserializing the serialized data.
///
/// <para>The numbers of the values are Java's, since they are also sent to other machines, as one byte. So
/// the maximum number of supported data types is 128.</para>
///
/// <para>PORT NOTE: this is Java's <c>Buffer.DataType</c>. Its methods are in
/// <see cref="BufferDataTypes"/>.</para>
/// </summary>
public enum BufferDataType : byte
{
    /// <summary>Indicates that there is no buffer.</summary>
    None = 0,

    /// <summary>Indicates that this buffer represents a non-event data buffer.</summary>
    DataBuffer = 1,

    /// <summary>
    /// Indicates that this buffer represents serialized data of an event. Note that this type can be further
    /// divided into more fine-grained event types like <see cref="AlignedCheckpointBarrier"/> and etc.
    /// </summary>
    EventBuffer = 2,

    /// <summary>Same as <see cref="EventBuffer"/>, but the event has been prioritized (e.g. it skipped
    /// buffers).</summary>
    PrioritizedEventBuffer = 3,

    /// <summary>Indicates that this buffer represents a serialized checkpoint barrier of aligned exactly-once
    /// checkpoint mode.</summary>
    AlignedCheckpointBarrier = 4,

    /// <summary>Indicates that this buffer represents a serialized checkpoint barrier of aligned exactly-once
    /// checkpoint mode, that can be time-out'ed to an unaligned checkpoint barrier.</summary>
    TimeoutableAlignedCheckpointBarrier = 5,

    /// <summary>Indicates that this subpartition state is fully recovered (emitted). Further data can be
    /// consumed after unblocking.</summary>
    RecoveryCompletion = 6,

    /// <summary>Indicates that a segment is finished in a subpartition.</summary>
    EndOfSegment = 7,

    /// <summary>Indicates that this buffer represents a non-event data buffer, and that at the end of this
    /// buffer there is no data cut and split into the next buffer.</summary>
    DataBufferWithClearEnd = 8,

    /// <summary>Indicates that there will be no more data buffer in a subpartition.</summary>
    EndOfData = 9,

    /// <summary>Marks a subpartition as fully consumed.</summary>
    EndOfPartition = 10,

    /// <summary>Contains the metadata used during a recovery process.</summary>
    RecoveryMetadata = 11,

    /// <summary>Indicates that this buffer represents a serialized watermark, which needs to be
    /// aligned.</summary>
    AlignedWatermarkEvent = 12,

    /// <summary>Indicates that this buffer represents a serialized watermark, which does not need to be
    /// aligned.</summary>
    UnalignedWatermarkEvent = 13,
}
