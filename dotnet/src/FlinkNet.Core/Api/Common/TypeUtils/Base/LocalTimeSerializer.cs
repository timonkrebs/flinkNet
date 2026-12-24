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
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// Type serializer for <see cref="TimeOnly"/>, which stands in for Java's <c>LocalTime</c>.
///
/// <para>PORT NOTE: the format has nanoseconds, but .NET's times only have a precision of 100 ns. The
/// last two digits are dropped when reading.</para>
/// </summary>
[Internal]
public sealed class LocalTimeSerializer : NullSupportingSerializer<TimeOnly>
{
    /// <summary>Sharable instance of the LocalTimeSerializer.</summary>
    public static readonly LocalTimeSerializer Instance = new();

    private const byte NullHour = 0x80;

    public override TimeOnly CreateInstance() => TimeOnly.MinValue;

    public override int Length => 7;

    public override void Serialize(TimeOnly record, IDataOutputView target)
    {
        target.WriteByte(record.Hour);
        target.WriteByte(record.Minute);
        target.WriteByte(record.Second);
        target.WriteInt(GetNano(record.Ticks));
    }

    /// <summary>Returns the nanoseconds since the start of the second.</summary>
    internal static int GetNano(long ticks) =>
        (int)(ticks % TimeSpan.TicksPerSecond * TimeSpan.NanosecondsPerTick);

    public override void SerializeNull(IDataOutputView target)
    {
        target.WriteByte(NullHour);
        target.WriteShort(short.MinValue);
        target.WriteInt(int.MinValue);
    }

    public override bool TryDeserialize(IDataInputView source, out TimeOnly value)
    {
        byte hour = source.ReadByte();
        if (hour == NullHour)
        {
            source.ReadShort();
            source.ReadInt();
            value = default;
            return false;
        }
        var time = new TimeOnly(hour, source.ReadByte(), source.ReadByte());
        uint nano = (uint)source.ReadInt();
        ArgumentOutOfRangeException.ThrowIfGreaterThan(nano, 999_999_999u);
        value = new TimeOnly(time.Ticks + (nano / TimeSpan.NanosecondsPerTick));
        return true;
    }

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        target.WriteByte(source.ReadByte());
        target.WriteShort(source.ReadShort());
        target.WriteInt(source.ReadInt());
    }

    public override TypeSerializerSnapshot<TimeOnly> SnapshotConfiguration() =>
        new LocalTimeSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class LocalTimeSerializerSnapshot : SimpleTypeSerializerSnapshot<TimeOnly>
    {
        public LocalTimeSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
