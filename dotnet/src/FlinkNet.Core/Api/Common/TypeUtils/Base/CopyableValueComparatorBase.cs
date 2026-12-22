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
using FlinkNet.Types;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// Shared implementation of the comparators for mutable, copyable values. It compares with the
/// value's own <c>CompareTo</c> and hashes with its <c>GetHashCode</c>. The reference is a
/// private copy, so the caller may go on reusing the instance passed to
/// <see cref="SetReference"/>.
///
/// <para>PORT NOTE: Java repeats this code in every value comparator (<c>IntValueComparator</c>,
/// <c>LongValueComparator</c>, ...) and once more generically in <c>CopyableValueComparator</c>.
/// The port keeps the comparator classes, but shares one implementation.</para>
/// </summary>
/// <typeparam name="T">The value type.</typeparam>
[Internal]
public abstract class CopyableValueComparatorBase<T> : TypeComparator<T>
    where T : class, IComparable<T>, ICopyableValue<T>, new()
{
    private readonly T _reference = new();

    // the two values that CompareSerialized reads
    private readonly T _first = new();

    private readonly T _second = new();

    // For use by GetFlatComparators
    private readonly TypeComparator[] _comparators;

    protected CopyableValueComparatorBase(bool ascending)
    {
        AscendingComparison = ascending;
        _comparators = [this];
    }

    /// <summary>Whether this comparator orders ascending.</summary>
    protected bool AscendingComparison { get; }

    public override int Hash(T record) => record.GetHashCode();

    public override void SetReference(T toCompare) => toCompare.CopyTo(_reference);

    public override bool EqualToReference(T candidate) => candidate.Equals(_reference);

    public override int CompareToReference(TypeComparator<T> referencedComparator)
    {
        T otherReference = ((CopyableValueComparatorBase<T>)referencedComparator)._reference;
        int comp = otherReference.CompareTo(_reference);
        return AscendingComparison ? comp : -comp;
    }

    public override int Compare(T first, T second)
    {
        int comp = first.CompareTo(second);
        return AscendingComparison ? comp : -comp;
    }

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: Java reads the first record into the reference and so silently
    /// replaces the one set by <c>setReference</c>. The port reads into a separate instance, so
    /// the reference stays as it was set.</remarks>
    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        _first.Read(firstSource);
        _second.Read(secondSource);
        int comp = _first.CompareTo(_second);
        return AscendingComparison ? comp : -comp;
    }

    public override bool SupportsNormalizedKey => _reference is INormalizableKey<T>;

    // The casts below fail for values without a normalized key (FloatValue, DoubleValue), as in
    // Java; callers check SupportsNormalizedKey first.

    public override int NormalizeKeyLen => ((INormalizableKey<T>)_reference).MaxNormalizedKeyLen;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => keyBytes < NormalizeKeyLen;

    public override void PutNormalizedKey(T record, MemorySegment target, int offset, int numBytes) =>
        ((INormalizableKey<T>)record).CopyNormalizedKey(target, offset, numBytes);

    public override bool InvertNormalizedKey => !AscendingComparison;

    public override int ExtractKeys(object record, object?[] target, int index)
    {
        target[index] = record;
        return 1;
    }

    public override TypeComparator[] GetFlatComparators() => _comparators;

    // --------------------------------------------------------------------------------------------
    // unsupported normalization
    // --------------------------------------------------------------------------------------------

    public override bool SupportsSerializationWithKeyNormalization => false;

    public override void WriteWithKeyNormalization(T record, IDataOutputView target) =>
        throw new NotSupportedException();

    public override T ReadWithKeyDenormalization(T reuse, IDataInputView source) =>
        throw new NotSupportedException();
}
