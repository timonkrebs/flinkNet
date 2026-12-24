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
using FlinkNet.Util;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// Serializer for serializing/deserializing <see cref="decimal"/> values including null values.
///
/// <para>PORT NOTE: <c>decimal</c> stands in for <c>BigDecimal</c>, and has the same format: the digits as
/// in the <see cref="BigIntSerializer"/>, and their scale. A <c>BigDecimal</c> can be larger and more
/// precise. Reading a number that does not fit into a <c>decimal</c> is an error.</para>
/// </summary>
[Internal]
public sealed class BigDecSerializer : NullSupportingSerializer<decimal>
{
    /// <summary>Sharable instance of the BigDecSerializer.</summary>
    public static readonly BigDecSerializer Instance = new();

    private const int MaxScale = 28;

    /// <summary>The digits of a decimal are a number of 96 bits, which takes 13 bytes with its
    /// sign.</summary>
    private const int MaxUnscaledBytes = 13;

    private static readonly Int128 MaxUnscaledValue = JavaPrimitives.GetUnscaledValue(decimal.MaxValue);

    public override decimal CreateInstance() => decimal.Zero;

    public override int Length => -1;

    public override void Serialize(decimal record, IDataOutputView target)
    {
        SerializeUnscaledValue(JavaPrimitives.GetUnscaledValue(record), target);
        target.WriteInt(record.Scale);
    }

    public override void SerializeNull(IDataOutputView target) =>
        BigIntSerializer.Instance.SerializeNull(target);

    public override bool TryDeserialize(IDataInputView source, out decimal value)
    {
        int length = source.ReadInt();
        if (length == 0)
        {
            value = default;
            return false;
        }

        Int128 unscaledValue = length switch
        {
            1 => 0,
            2 => 1,
            3 => 10,
            _ => ReadBytes(source, length - 4),
        };
        int scale = source.ReadInt();
        Int128 magnitude = Int128.Abs(unscaledValue);
        if (magnitude > MaxUnscaledValue || scale is < 0 or > MaxScale)
        {
            throw CreateOutOfRangeException();
        }
        value = new decimal(
            (int)magnitude,
            (int)(magnitude >> 32),
            (int)(magnitude >> 64),
            Int128.IsNegative(unscaledValue),
            (byte)scale);
        return true;
    }

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        bool isNull = BigIntSerializer.CopyBigInteger(source, target);
        if (!isNull)
        {
            target.WriteInt(source.ReadInt());
        }
    }

    // ------------------------------------------------------------------------

    /// <summary>Does the same as the <see cref="BigIntSerializer"/>, but does not need any objects.</summary>
    private static void SerializeUnscaledValue(Int128 value, IDataOutputView target)
    {
        if (value == 0)
        {
            target.WriteInt(1);
        }
        else if (value == 1)
        {
            target.WriteInt(2);
        }
        else if (value == 10)
        {
            target.WriteInt(3);
        }
        else
        {
            // the bits that differ from the sign bit, and one sign bit
            int length = ((128 - (int)Int128.LeadingZeroCount(value ^ (value >> 127))) / 8) + 1;
            target.WriteInt(length + 4);
            for (int i = length - 1; i >= 0; i--)
            {
                target.WriteByte((int)(value >> (8 * i)));
            }
        }
    }

    private static Int128 ReadBytes(IDataInputView source, int length)
    {
        if (length is < 1 or > MaxUnscaledBytes)
        {
            throw CreateOutOfRangeException();
        }
        // the first byte has the sign
        Int128 value = (sbyte)source.ReadByte();
        for (int i = 1; i < length; i++)
        {
            value = (value << 8) | source.ReadByte();
        }
        return value;
    }

    private static IOException CreateOutOfRangeException() =>
        new("The serialized number does not fit into a " + typeof(decimal) + ".");

    public override TypeSerializerSnapshot<decimal> SnapshotConfiguration() =>
        new BigDecSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class BigDecSerializerSnapshot : SimpleTypeSerializerSnapshot<decimal>
    {
        public BigDecSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
