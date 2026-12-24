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
/// Comparator for comparing <see cref="DateTimeOffset"/> values.
///
/// <para>PORT NOTE: like equality in .NET, it ignores the offset from UTC, which Java's <c>Instant</c>
/// does not have. The same point in time is the same key, whatever its offset.</para>
/// </summary>
[Internal]
public sealed class InstantComparator : BasicTypeComparator<DateTimeOffset>
{
    /// <summary>The seconds of Java's <c>Instant.MIN</c>.</summary>
    private const long SecondsMinValue = -31557014167219200L;

    private const int SecondsBytes = 8;

    private const int NanosBytes = 4;

    public InstantComparator(bool ascending)
        : base(ascending)
    {
    }

    protected override int CompareValues(DateTimeOffset first, DateTimeOffset second) =>
        first.CompareTo(second);

    protected override int JavaHashCode(DateTimeOffset value) => JavaPrimitives.HashCode(value);

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        int comp = firstSource.ReadLong().CompareTo(secondSource.ReadLong());
        if (comp == 0)
        {
            comp = firstSource.ReadInt().CompareTo(secondSource.ReadInt());
        }
        return AscendingComparison ? comp : -comp;
    }

    public override bool SupportsNormalizedKey => true;

    public override int NormalizeKeyLen => SecondsBytes + NanosBytes;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => keyBytes < NormalizeKeyLen;

    public override void PutNormalizedKey(
        DateTimeOffset record, MemorySegment target, int offset, int numBytes)
    {
        NormalizedKeyUtil.PutUnsignedLongNormalizedKey(
            record.ToUnixTimeSeconds() - SecondsMinValue, target, offset, Math.Min(numBytes, SecondsBytes));
        NormalizedKeyUtil.PutUnsignedIntegerNormalizedKey(
            LocalTimeSerializer.GetNano(record.UtcTicks),
            target,
            offset + SecondsBytes,
            numBytes - SecondsBytes);
    }

    public override InstantComparator Duplicate() => new(AscendingComparison);
}
