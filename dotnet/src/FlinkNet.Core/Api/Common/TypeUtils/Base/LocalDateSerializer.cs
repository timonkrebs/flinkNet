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
/// Type serializer for <see cref="DateOnly"/>, which stands in for Java's <c>LocalDate</c>.
/// </summary>
[Internal]
public sealed class LocalDateSerializer : NullSupportingSerializer<DateOnly>
{
    /// <summary>Sharable instance of the LocalDateSerializer.</summary>
    public static readonly LocalDateSerializer Instance = new();

    private const int NullYear = int.MinValue;

    public override DateOnly CreateInstance() => new(1970, 1, 1);

    public override int Length => 6;

    public override void Serialize(DateOnly record, IDataOutputView target)
    {
        (int year, int month, int day) = record;
        target.WriteInt(year);
        target.WriteByte(month);
        target.WriteByte(day);
    }

    public override void SerializeNull(IDataOutputView target)
    {
        target.WriteInt(NullYear);
        target.WriteShort(short.MinValue);
    }

    public override bool TryDeserialize(IDataInputView source, out DateOnly value)
    {
        int year = source.ReadInt();
        if (year == NullYear)
        {
            source.ReadShort();
            value = default;
            return false;
        }
        value = new DateOnly(year, source.ReadByte(), source.ReadByte());
        return true;
    }

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        target.WriteInt(source.ReadInt());
        target.WriteShort(source.ReadShort());
    }

    public override TypeSerializerSnapshot<DateOnly> SnapshotConfiguration() =>
        new LocalDateSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class LocalDateSerializerSnapshot : SimpleTypeSerializerSnapshot<DateOnly>
    {
        public LocalDateSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
