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
using FlinkNet.Core.Io;

namespace FlinkNet.Runtime.Io.Network.Api.Writer;

/// <summary>
/// A regular record-oriented runtime result writer.
///
/// <para>The ChannelSelectorRecordWriter extends the <see cref="RecordWriter{T}"/> and emits records to the
/// channel selected by the <see cref="IChannelSelector{T}"/> for regular <see cref="Emit(T)"/>.</para>
/// </summary>
/// <typeparam name="T">the type of the record that can be emitted with this record writer</typeparam>
public sealed class ChannelSelectorRecordWriter<T> : RecordWriter<T>
    where T : IIOReadableWritable
{
    internal ChannelSelectorRecordWriter(
        IResultPartitionWriter writer, IChannelSelector<T> channelSelector, long timeout, string? taskName)
        : base(writer, timeout, taskName)
    {
        ArgumentNullException.ThrowIfNull(channelSelector);
        ChannelSelector = channelSelector;
        ChannelSelector.Setup(NumberOfSubpartitions);
    }

    [VisibleForTesting]
    public IChannelSelector<T> ChannelSelector { get; }

    public override void Emit(T record) => Emit(record, ChannelSelector.SelectChannel(record));

    public override void BroadcastEmit(T record)
    {
        CheckErroneous();

        // Emitting to all subpartitions in a for loop can be better than calling
        // IResultPartitionWriter.BroadcastRecord because the BroadcastRecord
        // method incurs extra overhead.
        ReadOnlySpan<byte> serializedRecord = RecordWriter.SerializeRecord(Serializer, record);
        for (int subpartitionIndex = 0; subpartitionIndex < NumberOfSubpartitions; subpartitionIndex++)
        {
            Emit(serializedRecord, subpartitionIndex);
        }

        if (FlushAlways)
        {
            FlushAll();
        }
    }
}
