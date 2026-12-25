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

using System.Globalization;
using System.Text.RegularExpressions;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// Base class for the type information of tuples and of types with numbered fields like them.
///
/// <para>PORT NOTE: Java's <c>isCaseClass</c> is not ported, it is for the case classes of
/// Scala.</para>
/// </summary>
/// <typeparam name="T">The tuple type.</typeparam>
public abstract class TupleTypeInfoBase<T> : CompositeType<T>
{
    private readonly TypeInformation[] _types;

    protected TupleTypeInfoBase(params TypeInformation[] types)
    {
        ArgumentNullException.ThrowIfNull(types);
        foreach (TypeInformation type in types)
        {
            ArgumentNullException.ThrowIfNull(type, nameof(types));
        }
        _types = Array.ConvertAll(types, type => type.WithoutConversion);
        TotalFields = types.Sum(type => type.TotalFields);
    }

    public override bool IsBasicType => false;

    public override bool IsTupleType => true;

    public override int Arity => _types.Length;

    /// <summary>The field types.</summary>
    public IReadOnlyList<TypeInformation> FieldTypes => _types;

    public override int TotalFields { get; }

    /// <summary>
    /// Computes the flat field descriptors for the given field expression with the given offset.
    /// </summary>
    /// <param name="fieldExpression">The position of a field, with or without a leading <c>f</c>
    /// (<c>f1</c> or <c>1</c>). It can be followed by a dot and an expression for a field inside
    /// this field (<c>f1.f0</c>). <c>*</c> and <c>_</c> stand for all fields.</param>
    /// <param name="offset">The offset to use when computing the positions of the flat
    /// fields.</param>
    /// <param name="result">The list into which all flat field descriptors are inserted.</param>
    /// <exception cref="InvalidFieldReferenceException">If there is no such field.</exception>
    public override void GetFlatFields(
        string fieldExpression, int offset, List<FlatFieldDescriptor> result)
    {
        if (TupleFieldExpression.IsWildcard(fieldExpression))
        {
            foreach (TypeInformation type in _types)
            {
                if (type is ICompositeType nestedType)
                {
                    nestedType.GetFlatFields(TupleFieldExpression.SelectAll, offset, result);
                    offset += type.TotalFields;
                }
                else
                {
                    result.Add(new FlatFieldDescriptor(offset, type));
                    offset++;
                }
            }
            return;
        }

        if (!TryFindField(fieldExpression, out int pos, out string? tail))
        {
            throw new InvalidFieldReferenceException(
                $"Invalid {Description} field reference \"{fieldExpression}\".");
        }

        // compute the flat field position by adding skipped fields
        offset += _types.Take(pos).Sum(type => type.TotalFields);
        GetFlatFields(GetTypeAt(pos), tail, offset, result);
    }

    /// <summary>Returns the type of the (nested) field at the given field expression
    /// position.</summary>
    /// <param name="fieldExpression">The position of a field, with or without a leading <c>f</c>
    /// (<c>f1</c> or <c>1</c>). It can be followed by a dot and an expression for a field inside
    /// this field (<c>f1.f0</c>). Wildcards are not allowed.</param>
    /// <returns>The type of the field at the given field expression.</returns>
    /// <exception cref="InvalidFieldReferenceException">If there is no such field.</exception>
    public override TypeInformation GetTypeAt(string fieldExpression)
    {
        if (TupleFieldExpression.IsWildcard(fieldExpression))
        {
            throw new InvalidFieldReferenceException("Wildcard expressions are not allowed here.");
        }
        if (!TryFindField(fieldExpression, out int pos, out string? tail))
        {
            throw new InvalidFieldReferenceException(
                $"Invalid format of {Description} field expression \"{fieldExpression}\".");
        }
        return GetTypeAt(GetTypeAt(pos), tail);
    }

    /// <inheritdoc/>
    /// <exception cref="IndexOutOfRangeException">If there is no field at the given
    /// position.</exception>
    public override TypeInformation GetTypeAt(int pos) => _types[pos];

    /// <summary>What error messages call this type.</summary>
    private protected virtual string Description => "tuple";

    /// <summary>Finds the field that an expression refers to.</summary>
    /// <param name="fieldExpression">The expression, which is not a wildcard.</param>
    /// <param name="pos">The position of the field.</param>
    /// <param name="tail">The expression for a field inside this field, or null for the field
    /// itself.</param>
    /// <returns>Whether the expression is well-formed.</returns>
    /// <exception cref="InvalidFieldReferenceException">If there is no such field.</exception>
    private protected virtual bool TryFindField(string fieldExpression, out int pos, out string? tail)
    {
        bool isWellFormed =
            TupleFieldExpression.TryParse(fieldExpression, out string field, out pos, out tail);
        if (isWellFormed && pos >= Arity)
        {
            throw new InvalidFieldReferenceException(
                $"Tuple field expression \"{field}\" out of bounds of {this}.");
        }
        return isWellFormed;
    }

    // --------------------------------------------------------------------------------------------

    /// <summary>Collects the comparators of the key fields.</summary>
    /// <param name="typeInfo">The type of the records to compare.</param>
    /// <param name="createComparator">Creates the comparator of the records from the positions of the key
    /// fields, their comparators, and the serializers of all fields up to the last key field.</param>
    private protected sealed class TupleTypeComparatorBuilder(
        TupleTypeInfoBase<T> typeInfo,
        Func<int[], TypeComparator[], TypeSerializer[], TypeComparator<T>> createComparator)
        : ITypeComparatorBuilder
    {
        private readonly List<TypeComparator> _fieldComparators = [];

        private readonly List<int> _logicalKeyFields = [];

        public void InitializeTypeComparatorBuilder(int size)
        {
            _fieldComparators.EnsureCapacity(size);
            _logicalKeyFields.EnsureCapacity(size);
        }

        public void AddComparatorField(int fieldId, TypeComparator comparator)
        {
            _fieldComparators.Add(comparator);
            _logicalKeyFields.Add(fieldId);
        }

        public TypeComparator<T> CreateTypeComparator(ExecutionConfig config)
        {
            if (_fieldComparators.Count == 0)
            {
                throw new InvalidOperationException(
                    "No field comparators were defined for the TupleTypeComparatorBuilder.");
            }

            // to compare serialized records, all fields up to the last key have to be read
            TypeSerializer[] fieldSerializers = typeInfo.FieldTypes
                .Take(_logicalKeyFields.Max() + 1)
                .Select(type => type.CreateSerializer(config.SerializerConfig))
                .ToArray();

            return createComparator(
                _logicalKeyFields.ToArray(), _fieldComparators.ToArray(), fieldSerializers);
        }
    }

    // --------------------------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        obj is TupleTypeInfoBase<T> other
            && base.Equals(other)
            && _types.SequenceEqual(other._types);

    public override bool CanEqual(object obj) => obj is TupleTypeInfoBase<T>;

    public override int GetHashCode()
    {
        var hash = default(HashCode);
        hash.Add(base.GetHashCode());
        foreach (TypeInformation type in _types)
        {
            hash.Add(type);
        }
        return hash.ToHashCode();
    }

    public override string ToString() =>
        "Tuple" + Arity + (Arity > 0 ? "<" + string.Join<TypeInformation>(", ", _types) + ">" : "");

    public override bool HasDeterministicFieldOrder => true;
}

/// <summary>The expressions that refer to the fields of a <see cref="TupleTypeInfoBase{T}"/>.</summary>
internal static partial class TupleFieldExpression
{
    public const string SelectAll = "*";

    public const string SelectAllScala = "_";

    public static bool IsWildcard(string expression) => expression is SelectAll or SelectAllScala;

    /// <summary>Splits an expression such as <c>f1.f0</c>.</summary>
    /// <param name="expression">The expression.</param>
    /// <param name="field">The part that refers to a field of the tuple, <c>f1</c>.</param>
    /// <param name="pos">The position of this field, 1. A number that does not fit is
    /// <see cref="int.MaxValue"/>, and so out of the bounds of every tuple. PORT NOTE: Java throws
    /// a <c>NumberFormatException</c> for it.</param>
    /// <param name="tail">The part that refers to a field inside this field, <c>f0</c>, or
    /// null.</param>
    /// <returns>Whether the expression is well-formed.</returns>
    public static bool TryParse(string expression, out string field, out int pos, out string? tail)
    {
        Match match = FieldRegex().Match(expression);
        field = match.Groups["field"].Value;
        if (!int.TryParse(
            match.Groups["pos"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out pos))
        {
            pos = int.MaxValue;
        }
        tail = match.Groups["tail"].Success ? match.Groups["tail"].Value : null;
        return match.Success;
    }

    // Java's "." matches no line terminator, but .NET's only excludes \n
    [GeneratedRegex(@"\A(?<field>f?(?<pos>[0-9]+))(\.(?<tail>[^\n\r\u0085\u2028\u2029]+))?\z")]
    private static partial Regex FieldRegex();
}
