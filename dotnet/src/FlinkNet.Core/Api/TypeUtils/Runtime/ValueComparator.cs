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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Types;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Comparator for all comparable <see cref="IValue"/> types. It compares with the value's own
/// <c>CompareTo</c> and hashes with its <c>GetHashCode</c>. The reference is a private copy, so the
/// caller may go on reusing the instance passed to <see cref="SetReference"/>.
///
/// <para>PORT NOTE: Java repeats this code in <c>CopyableValueComparator</c> and in the comparator
/// of every standard value (<c>IntValueComparator</c>, <c>LongValueComparator</c>, ...). The port
/// keeps these classes, but they inherit the code from this one.</para>
/// </summary>
/// <typeparam name="T">The value type.</typeparam>
[Internal]
public class ValueComparator<T> : TypeComparator<T>
    where T : class, IValue, IComparable<T>, new()
{
    // the two values that CompareSerialized reads, created on first use
    private T? _first;

    private T? _second;

    // copies the references, created on first use
    private ValueSerializer<T>? _serializer;

    // For use by GetFlatComparators
    private readonly TypeComparator[] _comparators;

    public ValueComparator(bool ascending)
    {
        AscendingComparison = ascending;
        _comparators = [this];
    }

    /// <summary>Whether this comparator orders ascending.</summary>
    protected bool AscendingComparison { get; }

    /// <summary>The private copy of the reference, null if none has been set.</summary>
    private protected T? Reference { get; set; }

    public override int Hash(T record) => record.GetHashCode();

    public override void SetReference(T toCompare) =>
        Reference = (_serializer ??= new ValueSerializer<T>()).Copy(toCompare);

    public override bool EqualToReference(T candidate) => candidate.Equals(Reference);

    public override int CompareToReference(TypeComparator<T> referencedComparator)
    {
        T otherReference = RequireReference(((ValueComparator<T>)referencedComparator).Reference);
        int comp = otherReference.CompareTo(RequireReference(Reference));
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
        T first = _first ??= new T();
        T second = _second ??= new T();
        first.Read(firstSource);
        second.Read(secondSource);
        int comp = first.CompareTo(second);
        return AscendingComparison ? comp : -comp;
    }

    public override bool SupportsNormalizedKey =>
        typeof(INormalizableKey<T>).IsAssignableFrom(typeof(T));

    // The casts below fail for values without a normalized key (FloatValue, DoubleValue), as in
    // Java; callers check SupportsNormalizedKey first.

    public override int NormalizeKeyLen =>
        ((INormalizableKey<T>)(Reference ?? (_first ??= new T()))).MaxNormalizedKeyLen;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => keyBytes < NormalizeKeyLen;

    public override void PutNormalizedKey(T record, MemorySegment target, int offset, int numBytes) =>
        ((INormalizableKey<T>)record).CopyNormalizedKey(target, offset, numBytes);

    public override bool InvertNormalizedKey => !AscendingComparison;

    public override TypeComparator<T> Duplicate() => new ValueComparator<T>(AscendingComparison);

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

    private static T RequireReference(T? reference) =>
        reference ?? throw new InvalidOperationException("No reference has been set.");
}
