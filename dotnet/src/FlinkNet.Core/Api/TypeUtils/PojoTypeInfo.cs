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


using System.Reflection;
using System.Text.RegularExpressions;
using FlinkNet.Annotations;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// TypeInformation for plain classes with named fields. Flink refers to them as POJOs. A type is
/// considered a Flink POJO type, if it fulfills the conditions below.
///
/// <list type="bullet">
/// <item><description>It is a public class.</description></item>
/// <item><description>It has a public parameterless constructor.</description></item>
/// <item><description>All non-static fields in the class (and all base classes) are either public, or hold
/// the value of a property with a public getter and a public setter. Fields with
/// <c>[NonSerialized]</c> are ignored.</description></item>
/// <item><description>It is a variable-length, null-aware composite type with non-deterministic field
/// order. Every field can be null, unless its type is a non-nullable value type.</description></item>
/// </list>
///
/// <para>Record classes can also be used as valid POJOs. The properties that their constructor sets do
/// not need a setter. In this case Flink will use the constructor to create the objects.</para>
///
/// <para>PORT NOTE: Java looks for getter and setter methods, while the port looks for properties. The
/// name of the field is then that of the property. The setter can be init-only.</para>
/// </summary>
/// <typeparam name="T">The type represented by this type information.</typeparam>
[Public]
public class PojoTypeInfo<T> : CompositeType<T>
    where T : class
{
    private readonly PojoField[] _fields;

    /// <summary>Creates the type information of a POJO.</summary>
    /// <param name="fields">The fields, in any order.</param>
    /// <exception cref="ArgumentException">If the class or a field is not valid.</exception>
    [PublicEvolving]
    public PojoTypeInfo(IReadOnlyList<PojoField> fields)
    {
        ArgumentNullException.ThrowIfNull(fields);
        if (!typeof(T).IsPublic && !typeof(T).IsNestedPublic)
        {
            throw new ArgumentException($"POJO {typeof(T)} is not public");
        }
        _fields = [.. fields.OrderBy(field => field.Name, StringComparer.Ordinal)];
        CheckFields();
        TotalFields = _fields.Sum(field => field.TypeInformation.TotalFields);
    }

    [PublicEvolving]
    public override bool IsBasicType => false;

    [PublicEvolving]
    public override bool IsTupleType => false;

    [PublicEvolving]
    public override int Arity => _fields.Length;

    [PublicEvolving]
    public override int TotalFields { get; }

    /// <summary>
    /// Support for sorting POJOs that implement IComparable is not implemented yet. Since the order of
    /// fields in a POJO type is not well defined, sorting on fields gives only some undefined order.
    /// </summary>
    [PublicEvolving]
    public override bool IsSortKeyType => false;

    /// <summary>
    /// Checks that each field belongs to the POJO and has a unique name, and that its type information
    /// is that of its type.
    ///
    /// <para>PORT NOTE: Java does not check this.</para>
    /// </summary>
    private void CheckFields()
    {
        for (int i = 0; i < _fields.Length; i++)
        {
            FieldInfo field = _fields[i].Field;
            string name = _fields[i].Name;
            if (field.IsStatic || !field.DeclaringType!.IsAssignableFrom(typeof(T)))
            {
                throw new ArgumentException($"'{name}' is not a field of {typeof(T)}.");
            }
            if (i > 0 && name == _fields[i - 1].Name)
            {
                throw new ArgumentException($"{typeof(T)} has more than one field with the name '{name}'.");
            }
            Type typeClass = _fields[i].TypeInformation.TypeClass;
            if (!TypeConversion.IsAssignable(field.FieldType, typeClass))
            {
                throw new ArgumentException(
                    $"The field '{name}' is of type {field.FieldType}, but its type information is for"
                        + $" {typeClass}.");
            }
        }
    }

    /// <summary>
    /// Computes the flat field descriptors for the given field expression with the given offset.
    /// </summary>
    /// <param name="fieldExpression">The name of a field. It can be followed by a dot and an expression
    /// for a field inside this field (<c>Customer.Name</c>). <c>*</c> and <c>_</c> stand for all
    /// fields.</param>
    /// <param name="offset">The offset to use when computing the positions of the flat
    /// fields.</param>
    /// <param name="result">The list into which all flat field descriptors are inserted.</param>
    /// <exception cref="InvalidFieldReferenceException">If there is no such field.</exception>
    [PublicEvolving]
    public override void GetFlatFields(
        string fieldExpression, int offset, List<FlatFieldDescriptor> result)
    {
        if (TupleFieldExpression.IsWildcard(fieldExpression))
        {
            foreach (PojoField field in _fields)
            {
                if (field.TypeInformation is ICompositeType nestedType)
                {
                    nestedType.GetFlatFields(TupleFieldExpression.SelectAll, offset, result);
                    offset += field.TypeInformation.TotalFields;
                }
                else
                {
                    result.Add(new NamedFlatFieldDescriptor(field.Name, offset, field.TypeInformation));
                    offset++;
                }
            }
            return;
        }

        if (!PojoFieldExpression.TryParse(fieldExpression, out string name, out string? tail))
        {
            throw new InvalidFieldReferenceException(
                $"Invalid POJO field reference \"{fieldExpression}\".");
        }
        int pos = FindField(name);

        // compute the flat field position by adding skipped fields
        offset += _fields.Take(pos).Sum(field => field.TypeInformation.TotalFields);
        GetFlatFields(GetTypeAt(pos), tail, offset, result);
    }

    /// <summary>Returns the type of the (nested) field at the given field expression
    /// position.</summary>
    /// <param name="fieldExpression">The name of a field. It can be followed by a dot and an expression
    /// for a field inside this field (<c>Customer.Name</c>). Wildcards are not allowed.</param>
    /// <returns>The type of the field at the given field expression.</returns>
    /// <exception cref="InvalidFieldReferenceException">If there is no such field.</exception>
    [PublicEvolving]
    public override TypeInformation GetTypeAt(string fieldExpression)
    {
        if (!PojoFieldExpression.TryParse(fieldExpression, out string name, out string? tail))
        {
            throw new InvalidFieldReferenceException(
                fieldExpression.StartsWith('*') || fieldExpression.StartsWith('_')
                    ? "Wildcard expressions are not allowed here."
                    : $"Invalid format of POJO field expression \"{fieldExpression}\".");
        }
        return GetTypeAt(GetTypeAt(FindField(name)), tail);
    }

    private int FindField(string name) =>
        GetFieldIndex(name) is >= 0 and int pos
            ? pos
            : throw new InvalidFieldReferenceException($"Unable to find field \"{name}\" in type {this}.");

    /// <inheritdoc/>
    /// <exception cref="IndexOutOfRangeException">If there is no field at the given
    /// position.</exception>
    [PublicEvolving]
    public override TypeInformation GetTypeAt(int pos) => _fields[pos].TypeInformation;

    [PublicEvolving]
    protected override ITypeComparatorBuilder CreateTypeComparatorBuilder() =>
        new PojoTypeComparatorBuilder(this);

    private sealed class PojoTypeComparatorBuilder(PojoTypeInfo<T> typeInfo) : ITypeComparatorBuilder
    {
        private readonly List<TypeComparator> _fieldComparators = [];

        private readonly List<FieldInfo> _keyFields = [];

        public void InitializeTypeComparatorBuilder(int size)
        {
            _fieldComparators.EnsureCapacity(size);
            _keyFields.EnsureCapacity(size);
        }

        public void AddComparatorField(int fieldId, TypeComparator comparator)
        {
            _fieldComparators.Add(comparator);
            _keyFields.Add(typeInfo._fields[fieldId].Field);
        }

        public TypeComparator<T> CreateTypeComparator(ExecutionConfig config)
        {
            if (_keyFields.Count == 0)
            {
                throw new InvalidOperationException(
                    "No keys were defined for the PojoTypeComparatorBuilder.");
            }
            return new PojoComparator<T>(
                _keyFields.ToArray(),
                _fieldComparators.ToArray(),
                typeInfo.CreateSerializer(config.SerializerConfig));
        }
    }

    /// <summary>Returns the field at the given position. The fields are sorted by name.</summary>
    /// <exception cref="IndexOutOfRangeException">If there is no field at the given
    /// position.</exception>
    [PublicEvolving]
    public PojoField GetPojoFieldAt(int pos) => _fields[pos];

    [PublicEvolving]
    public override string[] GetFieldNames() => Array.ConvertAll(_fields, field => field.Name);

    [PublicEvolving]
    public override int GetFieldIndex(string fieldName) =>
        Array.FindIndex(_fields, field => field.Name == fieldName);

    /// <summary>PORT NOTE: Java uses Kryo or Avro instead if the configuration demands it. The port has
    /// neither, see <see cref="FlinkNet.Configuration.PipelineOptions"/>.</summary>
    [PublicEvolving]
    public override TypeSerializer<T> CreateSerializer(ISerializerConfig config) =>
        CreatePojoSerializer(config);

    public PojoSerializer<T> CreatePojoSerializer(ISerializerConfig config) =>
        new(
            Array.ConvertAll(_fields, field => field.TypeInformation.CreateSerializer(config)),
            Array.ConvertAll(_fields, field => field.Field),
            config);

    // --------------------------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        obj is PojoTypeInfo<T> other && base.Equals(other) && _fields.SequenceEqual(other._fields);

    public override int GetHashCode()
    {
        var hash = default(HashCode);
        hash.Add(base.GetHashCode());
        foreach (PojoField field in _fields)
        {
            hash.Add(field);
        }
        return hash.ToHashCode();
    }

    public override bool CanEqual(object obj) => obj is PojoTypeInfo<T>;

    public override string ToString()
    {
        IEnumerable<string> fields = _fields.Select(field => $"{field.Name}: {field.TypeInformation}");
        return $"PojoType<{typeof(T)}, fields = [{string.Join(", ", fields)}]>";
    }
}

/// <summary>The expressions that refer to the fields of a <see cref="PojoTypeInfo{T}"/>.</summary>
internal static partial class PojoFieldExpression
{
    /// <summary>Splits an expression such as <c>Customer.Name</c>.</summary>
    /// <param name="expression">The expression.</param>
    /// <param name="name">The name of a field of the POJO, <c>Customer</c>.</param>
    /// <param name="tail">The part that refers to a field inside this field, <c>Name</c>, or
    /// null.</param>
    /// <returns>Whether the expression is well-formed.</returns>
    public static bool TryParse(string expression, out string name, out string? tail)
    {
        Match match = FieldRegex().Match(expression);
        name = match.Groups["name"].Value;
        tail = match.Groups["tail"].Success ? match.Groups["tail"].Value : null;
        return match.Success;
    }

    // Java's "." matches no line terminator, but .NET's only excludes \n
    [GeneratedRegex(@"\A(?<name>[\p{L}_$][\p{L}0-9_$]*)(\.(?<tail>[^\n\r\u0085\u2028\u2029]+))?\z")]
    private static partial Regex FieldRegex();
}
