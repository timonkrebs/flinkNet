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

/// <summary>Comparator for comparing <see cref="TimeOnly"/> values.</summary>
[Internal]
public sealed class LocalTimeComparator : BasicTypeComparator<TimeOnly>
{
    public LocalTimeComparator(bool ascending)
        : base(ascending)
    {
    }

    protected override int CompareValues(TimeOnly first, TimeOnly second) => first.CompareTo(second);

    protected override int JavaHashCode(TimeOnly value) => JavaPrimitives.HashCode(value);

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        int comp = CompareSerializedLocalTime(firstSource, secondSource);
        return AscendingComparison ? comp : -comp;
    }

    /// <summary>Compares two serialized times in ascending order.</summary>
    internal static int CompareSerializedLocalTime(IDataInputView firstSource, IDataInputView secondSource)
    {
        // hour, minute, second and nanoseconds
        for (int i = 0; i < 3; i++)
        {
            int comp = firstSource.ReadByte() - secondSource.ReadByte();
            if (comp != 0)
            {
                return comp;
            }
        }
        return firstSource.ReadInt().CompareTo(secondSource.ReadInt());
    }

    public override bool SupportsNormalizedKey => true;

    public override int NormalizeKeyLen => 7;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => keyBytes < NormalizeKeyLen;

    public override void PutNormalizedKey(TimeOnly record, MemorySegment target, int offset, int numBytes)
    {
        long key = ((long)record.Hour << 56) | ((long)record.Minute << 48) | ((long)record.Second << 40);
        // the nanoseconds are an int, whose sign bit is inverted
        key |= (LocalTimeSerializer.GetNano(record.Ticks) | (1L << 31)) << 8;
        NormalizedKeyUtil.PutUnsignedLongNormalizedKey(key, target, offset, numBytes);
    }

    public override LocalTimeComparator Duplicate() => new(AscendingComparison);
}
