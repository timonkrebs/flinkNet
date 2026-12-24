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

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// Comparator for enums. Orders the constants by their numbers (see <see cref="EnumSerializer{T}"/>).
///
/// <para>PORT NOTE: the hash is that of the number. In Java, the hash of a constant is a different one in
/// every process. Java also writes the same normalized key for all constants if it has more than four
/// bytes.</para>
/// </summary>
/// <typeparam name="T">The enum.</typeparam>
[Internal]
public sealed class EnumComparator<T> : BasicTypeComparator<T>
    where T : struct, Enum
{
    private static readonly EnumSerializer<T> Serializer = new();

    public EnumComparator(bool ascending)
        : base(ascending)
    {
    }

    protected override int CompareValues(T first, T second) => Comparer<T>.Default.Compare(first, second);

    protected override int JavaHashCode(T value) => value.GetHashCode();

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        int comp = firstSource.ReadInt().CompareTo(secondSource.ReadInt());
        return AscendingComparison ? comp : -comp;
    }

    public override bool SupportsNormalizedKey => true;

    public override int NormalizeKeyLen => 4;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => keyBytes < 4;

    /// <inheritdoc/>
    /// <exception cref="ArgumentException">If the value is not a constant of the enum.</exception>
    public override void PutNormalizedKey(T record, MemorySegment target, int offset, int numBytes) =>
        NormalizedKeyUtil.PutIntNormalizedKey(Serializer.GetOrdinal(record), target, offset, numBytes);

    public override EnumComparator<T> Duplicate() => new(AscendingComparison);
}
