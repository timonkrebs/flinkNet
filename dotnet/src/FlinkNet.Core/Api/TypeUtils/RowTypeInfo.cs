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
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Types;

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// <see cref="TypeInformation{T}"/> for <see cref="Row"/>.
///
/// <para>Note: The implementations of <see cref="GetHashCode"/> and <see cref="Equals(object?)"/> do not
/// check field names because those don't matter during serialization and runtime. This might change in
/// future versions. See FLINK-14438 for more information.</para>
/// </summary>
[PublicEvolving]
public class RowTypeInfo : TupleTypeInfoBase<Row>
{
    private readonly string[] _fieldNames;

    /// <summary>Creates the type information of rows whose fields are called <c>f0</c>, <c>f1</c>,
    /// ...</summary>
    /// <param name="types">The types of the fields.</param>
    public RowTypeInfo(params TypeInformation[] types)
        : base(types) =>
        _fieldNames = types.Select((_, pos) => "f" + pos).ToArray();

    /// <summary>Creates the type information of rows with the given field names.</summary>
    /// <param name="types">The types of the fields.</param>
    /// <param name="fieldNames">The names of the fields.</param>
    /// <exception cref="ArgumentException">If there is not exactly one name for each field, or if two
    /// fields have the same name.</exception>
    public RowTypeInfo(TypeInformation[] types, string[] fieldNames)
        : base(types)
    {
        ArgumentNullException.ThrowIfNull(fieldNames);
        if (types.Length != fieldNames.Length)
        {
            throw new ArgumentException("Number of field types and names is different.");
        }
        if (fieldNames.Contains(null))
        {
            // PORT NOTE: Java allows one name to be null
            throw new ArgumentException("A field name is null.");
        }
        if (fieldNames.Distinct().Count() != fieldNames.Length)
        {
            throw new ArgumentException("Field names are not unique.");
        }
        _fieldNames = [.. fieldNames];
    }

    private protected override string Description => "Row";

    /// <inheritdoc/>
    /// <remarks>An expression starts with the name of a field or with its position. PORT NOTE: if there is
    /// no such field, Java throws an <c>IndexOutOfBoundsException</c> without a message.</remarks>
    private protected override bool TryFindField(string fieldExpression, out int pos, out string? tail)
    {
        if (PojoFieldExpression.TryParse(fieldExpression, out string field, out tail))
        {
            pos = GetFieldIndex(field);
        }
        else if (!TupleFieldExpression.TryParse(fieldExpression, out field, out pos, out tail))
        {
            return false;
        }
        return pos >= 0 && pos < Arity
            ? true
            : throw new InvalidFieldReferenceException(
                $"Unable to find field \"{field}\" in type {this}.");
    }

    public override TypeComparator<Row> CreateComparator(
        int[] logicalKeyFields, bool[] orders, int logicalFieldOffset, ExecutionConfig config)
    {
        var builder = new TupleTypeComparatorBuilder(
            this,
            (keyPositions, comparators, serializers) =>
                new RowComparator(Arity, keyPositions, comparators, serializers, orders));
        return CreateComparator(builder, logicalKeyFields, orders, logicalFieldOffset, config);
    }

    protected override ITypeComparatorBuilder CreateTypeComparatorBuilder() =>
        throw new InvalidOperationException("Cannot create comparator builder without orders.");

    public override string[] GetFieldNames() => [.. _fieldNames];

    public override int GetFieldIndex(string fieldName) => Array.IndexOf(_fieldNames, fieldName);

    public override TypeSerializer<Row> CreateSerializer(ISerializerConfig config)
    {
        var positionByName = new Dictionary<string, int>();
        for (int i = 0; i < _fieldNames.Length; i++)
        {
            positionByName.Add(_fieldNames[i], i);
        }
        return new RowSerializer(
            FieldTypes.Select(type => type.CreateSerializer(config)).ToArray(), positionByName);
    }

    public override bool CanEqual(object obj) => obj is RowTypeInfo;

    public override int GetHashCode() => base.GetHashCode();

    /// <summary>
    /// The equals method does only check for field types. Field names do not matter during runtime so we
    /// can consider rows with the same field types as equal. Use <see cref="SchemaEquals"/> for checking
    /// schema-equivalence.
    /// </summary>
    public override bool Equals(object? obj) => obj is RowTypeInfo && base.Equals(obj);

    public override string ToString()
    {
        IEnumerable<string> fields = _fieldNames.Zip(FieldTypes, (name, type) => name + ": " + type);
        return Arity == 0 ? "Row" : "Row(" + string.Join(", ", fields) + ")";
    }

    /// <summary>Tests whether an other object describes the same, schema-equivalent row
    /// information.</summary>
    public bool SchemaEquals(object? obj) =>
        Equals(obj) && _fieldNames.SequenceEqual(((RowTypeInfo)obj!)._fieldNames);

    /// <summary>Creates a <see cref="RowTypeInfo"/> with projected fields.</summary>
    /// <param name="rowType">The original RowTypeInfo whose fields are projected</param>
    /// <param name="fieldMapping">The field mapping of the projection</param>
    /// <returns>A RowTypeInfo with projected fields.</returns>
    public static RowTypeInfo ProjectFields(RowTypeInfo rowType, int[] fieldMapping) =>
        new(
            Array.ConvertAll(fieldMapping, rowType.GetTypeAt),
            Array.ConvertAll(fieldMapping, pos => rowType._fieldNames[pos]));
}
