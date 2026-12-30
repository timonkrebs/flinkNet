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

namespace FlinkNet.Runtime.Io.Network.Api.Writer;

/// <summary>
/// A special record-oriented runtime result writer only for broadcast mode.
///
/// <para>The BroadcastRecordWriter extends the <see cref="RecordWriter{T}"/> and emits records to all
/// channels for regular <see cref="Emit(T)"/>.</para>
/// </summary>
/// <typeparam name="T">the type of the record that can be emitted with this record writer</typeparam>
public sealed class BroadcastRecordWriter<T> : RecordWriter<T>
    where T : IIOReadableWritable
{
    internal BroadcastRecordWriter(IResultPartitionWriter writer, long timeout, string? taskName)
        : base(writer, timeout, taskName)
    {
    }

    public override void Emit(T record) => BroadcastEmit(record);

    public override void BroadcastEmit(T record)
    {
        CheckErroneous();

        TargetPartition.BroadcastRecord(RecordWriter.SerializeRecord(Serializer, record));

        if (FlushAlways)
        {
            FlushAll();
        }
    }
}
