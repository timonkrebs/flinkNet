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
/// Type serializer for <see cref="DateTime"/>, which stands in for Java's <c>LocalDateTime</c>.
///
/// <para>PORT NOTE: a <c>DateTime</c> also has a <see cref="DateTimeKind"/>, for example UTC. It is added
/// to Java's format as one more byte. A local time is read as the same time of day, even in another time
/// zone.</para>
/// </summary>
[Internal]
public sealed class LocalDateTimeSerializer : NullSupportingSerializer<DateTime>
{
    /// <summary>Sharable instance of the LocalDateTimeSerializer.</summary>
    public static readonly LocalDateTimeSerializer Instance = new();

    private static readonly LocalDateSerializer DateSerializer = LocalDateSerializer.Instance;

    private static readonly LocalTimeSerializer TimeSerializer = LocalTimeSerializer.Instance;

    public override DateTime CreateInstance() =>
        DateSerializer.CreateInstance().ToDateTime(TimeSerializer.CreateInstance());

    public override int Length => DateSerializer.Length + TimeSerializer.Length + 1;

    public override void Serialize(DateTime record, IDataOutputView target)
    {
        DateSerializer.Serialize(DateOnly.FromDateTime(record), target);
        TimeSerializer.Serialize(TimeOnly.FromDateTime(record), target);
        target.WriteByte((int)record.Kind);
    }

    public override void SerializeNull(IDataOutputView target)
    {
        DateSerializer.SerializeNull(target);
        TimeSerializer.SerializeNull(target);
        target.WriteByte((int)DateTimeKind.Unspecified);
    }

    public override bool TryDeserialize(IDataInputView source, out DateTime value)
    {
        bool hasDate = DateSerializer.TryDeserialize(source, out DateOnly date);
        bool hasTime = TimeSerializer.TryDeserialize(source, out TimeOnly time);
        var kind = (DateTimeKind)source.ReadByte();
        if (hasDate != hasTime)
        {
            throw new IOException("Exactly one of date and time is null.");
        }
        value = date.ToDateTime(time, kind);
        return hasDate;
    }

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        DateSerializer.Copy(source, target);
        TimeSerializer.Copy(source, target);
        target.WriteByte(source.ReadByte());
    }

    public override TypeSerializerSnapshot<DateTime> SnapshotConfiguration() =>
        new LocalDateTimeSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class LocalDateTimeSerializerSnapshot : SimpleTypeSerializerSnapshot<DateTime>
    {
        public LocalDateTimeSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
