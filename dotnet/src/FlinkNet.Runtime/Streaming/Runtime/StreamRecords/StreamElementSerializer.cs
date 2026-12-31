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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;

namespace FlinkNet.Streaming.Runtime.StreamRecords;

/// <summary>
/// Serializer for <see cref="StreamRecord{T}"/>, <see cref="Watermark"/>, <see cref="LatencyMarker"/>, and
/// <see cref="WatermarkStatus"/>.
///
/// <para>This does not behave like a normal <see cref="TypeSerializer{T}"/>, instead, this is only used at
/// the stream task/operator level for transmitting StreamRecords and Watermarks.</para>
/// </summary>
/// <typeparam name="T">The type of value in the StreamRecord</typeparam>
[Internal]
public sealed class StreamElementSerializer<T> : TypeSerializer<StreamElement>
{
    private const byte TagRecordWithTimestamp = 0;
    private const byte TagRecordWithoutTimestamp = 1;
    private const byte TagWatermark = 2;
    private const byte TagLatencyMarker = 3;
    private const byte TagStreamStatus = 4;
    private const byte TagRecordAttributes = 5;
    private const byte TagInternalWatermark = 6;

    public StreamElementSerializer(TypeSerializer<T> serializer)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        if (typeof(T) == typeof(StreamElement))
        {
            throw new ArgumentException(
                "StreamElementSerializer given to StreamElementSerializer as value TypeSerializer: "
                    + serializer);
        }

        ContainedTypeSerializer = serializer;
    }

    public TypeSerializer<T> ContainedTypeSerializer { get; }

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    public override bool IsImmutableType => false;

    public override TypeSerializer<StreamElement> Duplicate()
    {
        TypeSerializer<T> copy = ContainedTypeSerializer.Duplicate();
        return ReferenceEquals(copy, ContainedTypeSerializer) ? this : new StreamElementSerializer<T>(copy);
    }

    public override StreamElement CreateInstance() =>
        new StreamRecord<T>(ContainedTypeSerializer.CreateInstance());

    public override int Length => -1;

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: Java can't copy <see cref="RecordAttributes"/>, although they never
    /// change.</remarks>
    public override StreamElement Copy(StreamElement from) =>
        from is StreamRecord<T> record
            ? record.Copy(ContainedTypeSerializer.Copy(record.Value))
            : CheckImmutable(from);

    /// <inheritdoc/>
    public override StreamElement Copy(StreamElement from, StreamElement reuse)
    {
        if (from is not StreamRecord<T> fromRecord)
        {
            return CheckImmutable(from);
        }

        StreamRecord<T> reuseRecord = reuse.AsRecord<T>();
        return fromRecord.CopyTo(
            ContainedTypeSerializer.Copy(fromRecord.Value, reuseRecord.Value), reuseRecord);
    }

    private static StreamElement CheckImmutable(StreamElement element) =>
        element.IsRecord
            ? throw new InvalidCastException($"The value is not of the type {typeof(T)}: {element}")
            : element;

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        byte tag = (byte)source.ReadByte();
        target.Write(tag);
        switch (tag)
        {
            case TagRecordWithTimestamp:
                // move timestamp
                target.WriteLong(source.ReadLong());
                ContainedTypeSerializer.Copy(source, target);
                break;
            case TagRecordWithoutTimestamp:
                ContainedTypeSerializer.Copy(source, target);
                break;
            case TagWatermark:
                target.WriteLong(source.ReadLong());
                break;
            case TagInternalWatermark:
                target.WriteInt(source.ReadInt());
                target.WriteLong(source.ReadLong());
                break;
            case TagStreamStatus:
                target.WriteInt(source.ReadInt());
                break;
            case TagLatencyMarker:
                target.WriteLong(source.ReadLong());
                target.WriteLong(source.ReadLong());
                target.WriteLong(source.ReadLong());
                target.WriteInt(source.ReadInt());
                break;
            case TagRecordAttributes:
                target.WriteBoolean(source.ReadBoolean());
                break;
            default:
                throw CorruptStream(tag);
        }
    }

    public override void Serialize(StreamElement record, IDataOutputView target)
    {
        switch (record)
        {
            case StreamRecord<T> streamRecord:
                if (streamRecord.HasTimestamp)
                {
                    target.Write(TagRecordWithTimestamp);
                    target.WriteLong(streamRecord.Timestamp);
                }
                else
                {
                    target.Write(TagRecordWithoutTimestamp);
                }

                ContainedTypeSerializer.Serialize(streamRecord.Value, target);
                break;
            case Watermark watermark:
                if (watermark is InternalWatermark internalWatermark)
                {
                    target.Write(TagInternalWatermark);
                    target.WriteInt(internalWatermark.SubpartitionIndex);
                }
                else
                {
                    target.Write(TagWatermark);
                }

                target.WriteLong(watermark.Timestamp);
                break;
            case WatermarkStatus status:
                target.Write(TagStreamStatus);
                target.WriteInt(status.Status);
                break;
            case LatencyMarker marker:
                target.Write(TagLatencyMarker);
                target.WriteLong(marker.MarkedTime);
                target.WriteLong(marker.OperatorId.LowerPart);
                target.WriteLong(marker.OperatorId.UpperPart);
                target.WriteInt(marker.SubtaskIndex);
                break;
            case RecordAttributes attributes:
                target.Write(TagRecordAttributes);
                target.WriteBoolean(attributes.IsBacklog);
                break;
            default:
                throw new ArgumentException($"The element can't be serialized: {record}");
        }
    }

    public override StreamElement Deserialize(IDataInputView source)
    {
        byte tag = (byte)source.ReadByte();
        switch (tag)
        {
            case TagRecordWithTimestamp:
                long timestamp = source.ReadLong();
                return new StreamRecord<T>(ContainedTypeSerializer.Deserialize(source), timestamp);
            case TagRecordWithoutTimestamp:
                return new StreamRecord<T>(ContainedTypeSerializer.Deserialize(source));
            default:
                return DeserializeOtherElement(tag, source);
        }
    }

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: in Java, a record without a timestamp keeps the one of the reused record, and a
    /// watermark status is reported as a corrupt stream.</remarks>
    public override StreamElement Deserialize(StreamElement reuse, IDataInputView source)
    {
        byte tag = (byte)source.ReadByte();
        if (tag is not (TagRecordWithTimestamp or TagRecordWithoutTimestamp))
        {
            return DeserializeOtherElement(tag, source);
        }

        StreamRecord<T> reuseRecord = reuse.AsRecord<T>();
        if (tag == TagRecordWithTimestamp)
        {
            reuseRecord.SetTimestamp(source.ReadLong());
        }
        else
        {
            reuseRecord.EraseTimestamp();
        }

        return reuseRecord.Replace(ContainedTypeSerializer.Deserialize(source));
    }

    private static StreamElement DeserializeOtherElement(byte tag, IDataInputView source)
    {
        switch (tag)
        {
            case TagWatermark:
                return new Watermark(source.ReadLong());
            case TagInternalWatermark:
                int subpartitionIndex = source.ReadInt();
                return new InternalWatermark(source.ReadLong(), subpartitionIndex);
            case TagStreamStatus:
                return new WatermarkStatus(source.ReadInt());
            case TagLatencyMarker:
                return new LatencyMarker(
                    source.ReadLong(),
                    new OperatorID(source.ReadLong(), source.ReadLong()),
                    source.ReadInt());
            case TagRecordAttributes:
                return new RecordAttributes(source.ReadBoolean());
            default:
                throw CorruptStream(tag);
        }
    }

    private static IOException CorruptStream(byte tag) => new($"Corrupt stream, found tag: {(sbyte)tag}");

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        obj is StreamElementSerializer<T> other
            && ContainedTypeSerializer.Equals(other.ContainedTypeSerializer);

    public override int GetHashCode() => ContainedTypeSerializer.GetHashCode();

    // --------------------------------------------------------------------------------------------
    // Serializer configuration snapshotting & compatibility
    //
    // This serializer may be used by Flink internal operators that need to checkpoint
    // buffered records. Therefore, it may be part of managed state and need to implement
    // the configuration snapshot and compatibility methods.
    // --------------------------------------------------------------------------------------------

    public override TypeSerializerSnapshot<StreamElement> SnapshotConfiguration() =>
        new StreamElementSerializerSnapshot<T>(this);
}
