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
using FlinkNet.Util;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>Comparator for comparing BigInteger values. Does not support null values.</summary>
[Internal]
public sealed class BigIntComparator : BasicTypeComparator<BigInteger>
{
    public BigIntComparator(bool ascending)
        : base(ascending)
    {
    }

    protected override int CompareValues(BigInteger first, BigInteger second) => first.CompareTo(second);

    protected override int JavaHashCode(BigInteger value) => JavaPrimitives.HashCode(value);

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource) =>
        Compare(
            BigIntSerializer.Instance.Deserialize(firstSource),
            BigIntSerializer.Instance.Deserialize(secondSource));

    public override bool SupportsNormalizedKey => true;

    public override int NormalizeKeyLen => int.MaxValue;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => true;

    /// <summary>
    /// Adds a normalized key containing the normalized number of bits and MSBs of the given record.
    /// 1 bit determines the sign (negative, zero/positive), 31 bit the bit length of the record.
    /// Remaining bytes contain the most significant bits of the record.
    /// </summary>
    public override void PutNormalizedKey(BigInteger record, MemorySegment target, int offset, int numBytes)
    {
        // the larger the bit length, the larger a positive value and the smaller a negative one
        int bitLength = (int)record.GetBitLength();
        NormalizedKeyUtil.PutIntNormalizedKey(
            record.Sign < 0 ? -1 - bitLength : bitLength, target, offset, Math.Min(numBytes, 4));
        if (numBytes <= 4)
        {
            return;
        }

        // fill remaining bytes with most significant bits
        byte[] bytes = record.ToByteArray();
        int bitPos = bitLength - 1;
        for (int i = 4; i < numBytes; i++)
        {
            int b = 0;
            for (int j = 0; j < 8 && bitPos >= 0; j++, bitPos--)
            {
                b = (b << 1) | ((bytes[bitPos / 8] >> (bitPos % 8)) & 1);
            }
            // the last byte might be partially filled, but that's ok within an equal bit length.
            // no need for padding bits.
            target.Put(offset + i, (byte)b);
        }
    }

    public override BigIntComparator Duplicate() => new(AscendingComparison);
}
