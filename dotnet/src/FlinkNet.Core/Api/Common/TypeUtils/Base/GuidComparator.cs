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

using System.Buffers.Binary;
using FlinkNet.Annotations;
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// Comparator for comparing <see cref="Guid"/> values. Their order is that of their texts.
///
/// <para>PORT NOTE: has no counterpart in Java, whose order of <c>UUID</c>s is another one.</para>
/// </summary>
[Internal]
public sealed class GuidComparator : BasicTypeComparator<Guid>
{
    public GuidComparator(bool ascending)
        : base(ascending)
    {
    }

    protected override int CompareValues(Guid first, Guid second) => first.CompareTo(second);

    protected override int JavaHashCode(Guid value) => JavaPrimitives.HashCode(value);

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        int comp = ((ulong)firstSource.ReadLong()).CompareTo((ulong)secondSource.ReadLong());
        if (comp == 0)
        {
            comp = ((ulong)firstSource.ReadLong()).CompareTo((ulong)secondSource.ReadLong());
        }
        return AscendingComparison ? comp : -comp;
    }

    public override bool SupportsNormalizedKey => true;

    public override int NormalizeKeyLen => 16;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => keyBytes < NormalizeKeyLen;

    public override void PutNormalizedKey(Guid record, MemorySegment target, int offset, int numBytes)
    {
        Span<byte> bytes = stackalloc byte[16];
        record.TryWriteBytes(bytes, bigEndian: true, out _);
        NormalizedKeyUtil.PutUnsignedLongNormalizedKey(
            BinaryPrimitives.ReadInt64BigEndian(bytes), target, offset, Math.Min(numBytes, 8));
        NormalizedKeyUtil.PutUnsignedLongNormalizedKey(
            BinaryPrimitives.ReadInt64BigEndian(bytes[8..]), target, offset + 8, numBytes - 8);
    }

    public override GuidComparator Duplicate() => new(AscendingComparison);
}
