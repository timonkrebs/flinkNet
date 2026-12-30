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

using FlinkNet.Core.Io;
using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Runtime.Io.Network.Api.Serialization;

/// <summary>Interface for turning sequences of memory segments into records.</summary>
public interface IRecordDeserializer<T>
    where T : IIOReadableWritable
{
    DeserializationResult GetNextRecord(T target);

    void SetNextBuffer(IBuffer buffer);

    void Clear();

    /// <summary>
    /// Gets the unconsumed buffer which needs to be persisted in unaligned checkpoint scenario.
    ///
    /// <para>Note that there might be no unconsumed buffer if the whole buffer was already consumed before
    /// and there are no partial length or data remained in the end of buffer.</para>
    /// </summary>
    IEnumerator<IBuffer> GetUnconsumedBuffer();
}

/// <summary>Status of the deserialization result.</summary>
public enum DeserializationResult
{
    PartialRecord,
    IntermediateRecordFromBuffer,
    LastRecordFromBuffer,
}

/// <summary>The properties of the <see cref="DeserializationResult"/>s.</summary>
public static class DeserializationResults
{
    public static bool IsFullRecord(this DeserializationResult result) =>
        result != DeserializationResult.PartialRecord;

    public static bool IsBufferConsumed(this DeserializationResult result) =>
        result != DeserializationResult.IntermediateRecordFromBuffer;
}
