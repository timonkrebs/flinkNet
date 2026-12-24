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
/// Comparator for comparing decimal values. Does not support null values.
///
/// <para>PORT NOTE: numbers with different trailing zeros, such as <c>1.5</c> and <c>1.50</c>, are the
/// same key, as they are equal in .NET. In Java, neither <c>equals</c> nor <c>hashCode</c> of a
/// <c>BigDecimal</c> ignores trailing zeros, but <c>compareTo</c> does.</para>
/// </summary>
[Internal]
public sealed class BigDecComparator : BasicTypeComparator<decimal>
{
    private const long SmallestMagnitude = int.MaxValue;

    private const long LargestMagnitude = (long)int.MinValue - int.MaxValue + 1;

    /// <summary>1, 10, 100, ... up to the largest power of ten that fits into a decimal.</summary>
    private static readonly Int128[] PowersOfTen = CreatePowersOfTen();

    public BigDecComparator(bool ascending)
        : base(ascending)
    {
    }

    private static Int128[] CreatePowersOfTen()
    {
        var powers = new Int128[29];
        powers[0] = 1;
        for (int i = 1; i < powers.Length; i++)
        {
            powers[i] = 10 * powers[i - 1];
        }
        return powers;
    }

    protected override int CompareValues(decimal first, decimal second) => first.CompareTo(second);

    protected override int JavaHashCode(decimal value) => JavaPrimitives.HashCode(value);

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource) =>
        Compare(
            BigDecSerializer.Instance.Deserialize(firstSource),
            BigDecSerializer.Instance.Deserialize(secondSource));

    public override bool SupportsNormalizedKey => true;

    public override int NormalizeKeyLen => 5;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => true;

    /// <summary>
    /// Adds a normalized key containing a normalized order of magnitude of the given record. 2 bits
    /// determine the sign (negative, zero, positive), 33 bits determine the magnitude. This method adds
    /// at most 5 bytes that contain information.
    ///
    /// <para>PORT NOTE: more bytes are filled with zeros, as by the other comparators. Java does not write
    /// them.</para>
    /// </summary>
    public override void PutNormalizedKey(decimal record, MemorySegment target, int offset, int numBytes)
    {
        // order of magnitude
        long mag = record.Scale - GetPrecision(record) + 1;

        // normalize value range: from 0 to (SmallestMagnitude + -1*LargestMagnitude)
        long normMag = mag - LargestMagnitude;

        // normalize value range dependent on sign:
        // 0 to (SmallestMagnitude + -1*LargestMagnitude)
        // OR (SmallestMagnitude + -1*LargestMagnitude) to 0
        // --> uses at most 33 bit (5 least-significant bytes)
        // zero has no magnitude, it has the 34th bit set, and positive values the 35th
        long signNormMag = Math.Sign(record) switch
        {
            < 0 => normMag,
            0 => 1L << 34,
            > 0 => (SmallestMagnitude - LargestMagnitude - normMag) | (1L << 35),
        };

        // the 5 least-significant bytes contain the value
        NormalizedKeyUtil.PutUnsignedLongNormalizedKey(signNormMag << 24, target, offset, numBytes);
    }

    /// <summary>Java's <c>BigDecimal.precision</c>, the number of digits. Not defined for 0.</summary>
    private static int GetPrecision(decimal value)
    {
        int index = Array.BinarySearch(PowersOfTen, Int128.Abs(JavaPrimitives.GetUnscaledValue(value)));
        return index >= 0 ? index + 1 : ~index;
    }

    public override BigDecComparator Duplicate() => new(AscendingComparison);
}
