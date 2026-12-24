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

using System.Numerics;
using FlinkNet.Annotations;
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// Serializer for serializing/deserializing <see cref="BigInteger"/> values including null values.
///
/// <para>PORT NOTE: the numbers 0, 1 and 10 have a short form. Java only uses it for its constants
/// <c>ZERO</c>, <c>ONE</c> and <c>TEN</c>, and writes other objects with these values like any other
/// number. Both forms can be read.</para>
/// </summary>
[Internal]
public sealed class BigIntSerializer : NullSupportingSerializer<BigInteger>
{
    /// <summary>Sharable instance of the BigIntSerializer.</summary>
    public static readonly BigIntSerializer Instance = new();

    private static readonly BigInteger Ten = 10;

    public override BigInteger CreateInstance() => BigInteger.Zero;

    public override int Length => -1;

    public override void Serialize(BigInteger record, IDataOutputView target)
    {
        // fast paths for 0, 1, 10
        if (record.IsZero)
        {
            target.WriteInt(1);
        }
        else if (record.IsOne)
        {
            target.WriteInt(2);
        }
        else if (record == Ten)
        {
            target.WriteInt(3);
        }
        else
        {
            byte[] bytes = record.ToByteArray(isBigEndian: true);
            // the length we write is offset by four, because of null and the short forms of 0, 1 and 10
            target.WriteInt(bytes.Length + 4);
            target.Write(bytes);
        }
    }

    public override void SerializeNull(IDataOutputView target) => target.WriteInt(0);

    public override bool TryDeserialize(IDataInputView source, out BigInteger value)
    {
        int length = source.ReadInt();
        value = length switch
        {
            0 => default,
            1 => BigInteger.Zero,
            2 => BigInteger.One,
            3 => Ten,
            _ => ReadBytes(source, length - 4),
        };
        return length != 0;
    }

    private static BigInteger ReadBytes(IDataInputView source, int length)
    {
        if (length < 1)
        {
            throw new IOException("The serialized number has no digits.");
        }
        var bytes = new byte[length];
        source.ReadFully(bytes);
        return new BigInteger(bytes, isBigEndian: true);
    }

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        CopyBigInteger(source, target);

    /// <summary>Copies a serialized number.</summary>
    /// <returns>Whether it is null.</returns>
    public static bool CopyBigInteger(IDataInputView source, IDataOutputView target)
    {
        int length = source.ReadInt();
        target.WriteInt(length);
        if (length > 4)
        {
            target.Write(source, length - 4);
        }
        return length == 0;
    }

    public override TypeSerializerSnapshot<BigInteger> SnapshotConfiguration() =>
        new BigIntSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class BigIntSerializerSnapshot : SimpleTypeSerializerSnapshot<BigInteger>
    {
        public BigIntSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
