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

/// <summary>Comparator for comparing <see cref="DateOnly"/> values.</summary>
[Internal]
public sealed class LocalDateComparator : BasicTypeComparator<DateOnly>
{
    public LocalDateComparator(bool ascending)
        : base(ascending)
    {
    }

    protected override int CompareValues(DateOnly first, DateOnly second) => first.CompareTo(second);

    protected override int JavaHashCode(DateOnly value) => JavaPrimitives.HashCode(value);

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        int comp = CompareSerializedLocalDate(firstSource, secondSource);
        return AscendingComparison ? comp : -comp;
    }

    /// <summary>Compares two serialized dates in ascending order.</summary>
    internal static int CompareSerializedLocalDate(IDataInputView firstSource, IDataInputView secondSource)
    {
        // year, month and day
        int comp = firstSource.ReadInt().CompareTo(secondSource.ReadInt());
        if (comp == 0)
        {
            comp = firstSource.ReadByte() - secondSource.ReadByte();
            if (comp == 0)
            {
                comp = firstSource.ReadByte() - secondSource.ReadByte();
            }
        }
        return comp;
    }

    public override bool SupportsNormalizedKey => true;

    public override int NormalizeKeyLen => 6;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => keyBytes < NormalizeKeyLen;

    public override void PutNormalizedKey(DateOnly record, MemorySegment target, int offset, int numBytes)
    {
        (int year, int month, int day) = record;
        NormalizedKeyUtil.PutLongNormalizedKey(
            ((long)year << 32) | ((long)month << 24) | ((long)day << 16), target, offset, numBytes);
    }

    public override LocalDateComparator Duplicate() => new(AscendingComparison);
}
