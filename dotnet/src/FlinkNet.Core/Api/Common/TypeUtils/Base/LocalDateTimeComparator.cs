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
/// Comparator for comparing <see cref="DateTime"/> values.
///
/// <para>PORT NOTE: like equality in .NET, it ignores the <see cref="DateTimeKind"/>, which Java's
/// <c>LocalDateTime</c> does not have.</para>
/// </summary>
[Internal]
public sealed class LocalDateTimeComparator : BasicTypeComparator<DateTime>
{
    private static readonly LocalDateComparator DateComparator = new(true);

    private static readonly LocalTimeComparator TimeComparator = new(true);

    public LocalDateTimeComparator(bool ascending)
        : base(ascending)
    {
    }

    protected override int CompareValues(DateTime first, DateTime second) => first.CompareTo(second);

    protected override int JavaHashCode(DateTime value) => JavaPrimitives.HashCode(value);

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        int comp = LocalDateComparator.CompareSerializedLocalDate(firstSource, secondSource);
        if (comp == 0)
        {
            comp = LocalTimeComparator.CompareSerializedLocalTime(firstSource, secondSource);
        }
        return AscendingComparison ? comp : -comp;
    }

    public override bool SupportsNormalizedKey => true;

    public override int NormalizeKeyLen => DateComparator.NormalizeKeyLen + TimeComparator.NormalizeKeyLen;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => keyBytes < NormalizeKeyLen;

    public override void PutNormalizedKey(DateTime record, MemorySegment target, int offset, int numBytes)
    {
        int dateLength = Math.Min(numBytes, DateComparator.NormalizeKeyLen);
        DateComparator.PutNormalizedKey(DateOnly.FromDateTime(record), target, offset, dateLength);
        TimeComparator.PutNormalizedKey(
            TimeOnly.FromDateTime(record), target, offset + dateLength, numBytes - dateLength);
    }

    public override LocalDateTimeComparator Duplicate() => new(AscendingComparison);
}
