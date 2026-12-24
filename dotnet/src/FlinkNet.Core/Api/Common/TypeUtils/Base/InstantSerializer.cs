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
/// Serializer for serializing/deserializing <see cref="DateTimeOffset"/> values including null values. A
/// <c>DateTimeOffset</c> stands in for Java's <c>Instant</c>.
///
/// <para>PORT NOTE: a <c>DateTimeOffset</c> also has an offset from UTC. It is added to Java's format as
/// two more bytes with the number of minutes. As for the <see cref="LocalTimeSerializer"/>, the last two
/// digits of the nanoseconds are dropped when reading.</para>
/// </summary>
[Internal]
public sealed class InstantSerializer : NullSupportingSerializer<DateTimeOffset>
{
    /// <summary>Sharable instance of the InstantSerializer.</summary>
    public static readonly InstantSerializer Instance = new();

    private const long NullSeconds = long.MinValue;

    // The nanos of a normal instant are between 0 and 999,999,999, therefore we can use int.MinValue to
    // represent null regardless of the supported range of seconds
    private const int NullNanos = int.MinValue;

    public override DateTimeOffset CreateInstance() => DateTimeOffset.UnixEpoch;

    public override int Length => 14;

    public override void Serialize(DateTimeOffset record, IDataOutputView target)
    {
        target.WriteLong(record.ToUnixTimeSeconds());
        target.WriteInt(LocalTimeSerializer.GetNano(record.UtcTicks));
        target.WriteShort(record.TotalOffsetMinutes);
    }

    public override void SerializeNull(IDataOutputView target)
    {
        target.WriteLong(NullSeconds);
        target.WriteInt(NullNanos);
        target.WriteShort(0);
    }

    public override bool TryDeserialize(IDataInputView source, out DateTimeOffset value)
    {
        long seconds = source.ReadLong();
        int nanos = source.ReadInt();
        short offsetMinutes = source.ReadShort();
        if (seconds == NullSeconds && nanos == NullNanos)
        {
            value = default;
            return false;
        }
        value = DateTimeOffset.FromUnixTimeSeconds(seconds)
            .AddTicks(nanos / TimeSpan.NanosecondsPerTick)
            .ToOffset(TimeSpan.FromMinutes(offsetMinutes));
        return true;
    }

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        target.WriteLong(source.ReadLong());
        target.WriteInt(source.ReadInt());
        target.WriteShort(source.ReadShort());
    }

    public override TypeSerializerSnapshot<DateTimeOffset> SnapshotConfiguration() =>
        new InstantSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class InstantSerializerSnapshot : SimpleTypeSerializerSnapshot<DateTimeOffset>
    {
        public InstantSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
