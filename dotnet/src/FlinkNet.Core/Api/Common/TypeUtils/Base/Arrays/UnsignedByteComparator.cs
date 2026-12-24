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

namespace FlinkNet.Api.Common.TypeUtils.Base.Arrays;

/// <summary>
/// Comparator for the elements of a <c>byte[]</c>.
///
/// <para>PORT NOTE: Java's bytes are signed, and .NET's are not. So here, <c>0xFF</c> is the largest
/// byte, and not the one before 0. The hash is that of Java.</para>
/// </summary>
[Internal]
internal sealed class UnsignedByteComparator(bool ascending) : BasicTypeComparator<byte>(ascending)
{
    protected override int CompareValues(byte first, byte second) => first.CompareTo(second);

    protected override int JavaHashCode(byte value) => unchecked((sbyte)value);

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource) =>
        Compare(firstSource.ReadByte(), secondSource.ReadByte());

    public override bool SupportsNormalizedKey => false;

    public override int NormalizeKeyLen => 0;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => throw new NotSupportedException();

    public override void PutNormalizedKey(byte record, MemorySegment target, int offset, int numBytes) =>
        throw new NotSupportedException();

    public override UnsignedByteComparator Duplicate() => new(AscendingComparison);
}
