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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.TypeUtils;

namespace FlinkNet.Api.Common.TypeUtils;

/// <summary>
/// Base type information class for Tuple and Pojo types.
///
/// <para>The class is taking care of serialization and comparators for Tuples as well.</para>
/// </summary>
/// <typeparam name="T">The composite type.</typeparam>
[Public]
public abstract class CompositeType<T> : TypeInformation<T>, ICompositeType
{
    [PublicEvolving]
    public override Type TypeClass => typeof(T);

    /// <inheritdoc/>
    [PublicEvolving]
    public virtual List<FlatFieldDescriptor> GetFlatFields(string fieldExpression)
    {
        var result = new List<FlatFieldDescriptor>();
        GetFlatFields(fieldExpression, 0, result);
        return result;
    }

    /// <inheritdoc/>
    [PublicEvolving]
    public abstract void GetFlatFields(
        string fieldExpression, int offset, List<FlatFieldDescriptor> result);

    /// <inheritdoc/>
    [PublicEvolving]
    public abstract TypeInformation GetTypeAt(string fieldExpression);

    /// <inheritdoc/>
    [PublicEvolving]
    public abstract TypeInformation GetTypeAt(int pos);

    /// <summary>Computes the flat field descriptors of a field of this type.</summary>
    /// <param name="fieldType">The type of the field.</param>
    /// <param name="tail">The expression for a field inside this field, or null for the field
    /// itself.</param>
    /// <param name="offset">The flat position of the field.</param>
    /// <param name="result">The list into which all flat field descriptors are inserted.</param>
    private protected static void GetFlatFields(
        TypeInformation fieldType, string? tail, int offset, List<FlatFieldDescriptor> result)
    {
        if (fieldType is ICompositeType compositeType)
        {
            compositeType.GetFlatFields(tail ?? TupleFieldExpression.SelectAll, offset, result);
        }
        else if (tail is null)
        {
            result.Add(new FlatFieldDescriptor(offset, fieldType));
        }
        else
        {
            throw NestedFieldOfAtomicType(tail, fieldType);
        }
    }

    /// <summary>Returns the type of a field, or of a field inside it.</summary>
    /// <param name="fieldType">The type of the field.</param>
    /// <param name="tail">The expression for a field inside this field, or null for the field
    /// itself.</param>
    private protected static TypeInformation GetTypeAt(TypeInformation fieldType, string? tail)
    {
        if (tail is null)
        {
            // we found the type
            return fieldType;
        }
        return fieldType is ICompositeType compositeType
            ? compositeType.GetTypeAt(tail)
            : throw NestedFieldOfAtomicType(tail, fieldType);
    }

    private static InvalidFieldReferenceException NestedFieldOfAtomicType(
        string tail, TypeInformation fieldType) =>
        new($"Nested field expression \"{tail}\" not possible on atomic type {fieldType}.");

    [PublicEvolving]
    protected abstract ITypeComparatorBuilder CreateTypeComparatorBuilder();

    /// <inheritdoc cref="ICompositeType.CreateComparator"/>
    [PublicEvolving]
    public virtual TypeComparator<T> CreateComparator(
        int[] logicalKeyFields, bool[] orders, int logicalFieldOffset, ExecutionConfig config) =>
        CreateComparator(
            CreateTypeComparatorBuilder(), logicalKeyFields, orders, logicalFieldOffset, config);

    private protected TypeComparator<T> CreateComparator(
        ITypeComparatorBuilder builder,
        int[] logicalKeyFields,
        bool[] orders,
        int logicalFieldOffset,
        ExecutionConfig config)
    {
        builder.InitializeTypeComparatorBuilder(logicalKeyFields.Length);

        for (int i = 0; i < logicalKeyFields.Length; i++)
        {
            if (!TryAddComparatorField(
                builder, logicalKeyFields[i], orders[i], logicalFieldOffset, config))
            {
                throw new ArgumentException(
                    $"Could not add a comparator for the logical key field index {i}.");
            }
        }

        return builder.CreateTypeComparator(config);
    }

    TypeComparator ICompositeType.CreateComparator(
        int[] logicalKeyFields, bool[] orders, int logicalFieldOffset, ExecutionConfig config) =>
        CreateComparator(logicalKeyFields, orders, logicalFieldOffset, config);

    /// <summary>Adds the comparator of the field that is, or contains, the logical key field.
    /// Returns false if there is no such field.</summary>
    private bool TryAddComparatorField(
        ITypeComparatorBuilder builder,
        int logicalKeyField,
        bool order,
        int logicalFieldOffset,
        ExecutionConfig config)
    {
        int logicalField = logicalFieldOffset; // this is the global/logical field number

        for (int localFieldId = 0;
            localFieldId < Arity && logicalField <= logicalKeyField;
            localFieldId++)
        {
            TypeInformation localFieldType = GetTypeAt(localFieldId);

            if (localFieldType is IAtomicType atomicType && logicalField == logicalKeyField)
            {
                // we found an atomic key --> create comparator
                builder.AddComparatorField(localFieldId, atomicType.CreateComparator(order, config));
                return true;
            }

            // the fields of a composite type count instead of the field itself, which is not
            // accessible for the user
            int numLogicalFields = 1;
            if (localFieldType is ICompositeType compositeType)
            {
                numLogicalFields = localFieldType.TotalFields;
                if (logicalKeyField < logicalField + numLogicalFields)
                {
                    // we found a composite type that is containing the logical key field we are
                    // looking for --> create comparator
                    builder.AddComparatorField(
                        localFieldId,
                        compositeType.CreateComparator([logicalKeyField], [order], logicalField, config));
                    return true;
                }
            }
            logicalField += numLogicalFields;
        }
        return false;
    }

    // --------------------------------------------------------------------------------------------

    /// <summary>Collects the comparators of the key fields and creates the comparator of the
    /// composite type from them.</summary>
    [PublicEvolving]
    protected interface ITypeComparatorBuilder
    {
        void InitializeTypeComparatorBuilder(int size);

        void AddComparatorField(int fieldId, TypeComparator comparator);

        TypeComparator<T> CreateTypeComparator(ExecutionConfig config);
    }

    /// <inheritdoc/>
    [PublicEvolving]
    public virtual bool HasField(string fieldName) => GetFieldIndex(fieldName) >= 0;

    [PublicEvolving]
    public override bool IsKeyType =>
        Enumerable.Range(0, Arity).All(pos => GetTypeAt(pos).IsKeyType);

    [PublicEvolving]
    public override bool IsSortKeyType =>
        Enumerable.Range(0, Arity).All(pos => GetTypeAt(pos).IsSortKeyType);

    /// <inheritdoc/>
    [PublicEvolving]
    public abstract string[] GetFieldNames();

    /// <inheritdoc/>
    [PublicEvolving]
    public virtual bool HasDeterministicFieldOrder => false;

    /// <inheritdoc/>
    [PublicEvolving]
    public abstract int GetFieldIndex(string fieldName);

    // --------------------------------------------------------------------------------------------

    public override bool Equals(object? obj) => obj is CompositeType<T> other && other.CanEqual(this);

    public override int GetHashCode() => typeof(T).GetHashCode();

    public override bool CanEqual(object obj) => obj is CompositeType<T>;

    public override string ToString() => GetType().Name + "<" + typeof(T).Name + ">";
}
