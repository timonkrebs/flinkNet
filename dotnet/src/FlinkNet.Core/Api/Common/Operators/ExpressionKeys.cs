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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Operators;

/// <summary>
/// Represents (nested) field access through string and integer-based keys.
///
/// <para>A string is the name of a field, such as <c>Customer</c>, or the path to a nested field, such as
/// <c>Customer.Country</c>. A field with a composite type stands for all fields inside it, and
/// <c>*</c> for all fields of the type. A type that has no fields can only be a key as a whole, with
/// <c>*</c>.</para>
///
/// <para>An integer is the position of a field in a tuple.</para>
/// </summary>
/// <typeparam name="T">The type of the records.</typeparam>
[Internal]
public class ExpressionKeys<T> : Keys<T>
{
    /// <summary>ExpressionKeys that is defined by the full data type.</summary>
    /// <exception cref="InvalidProgramException">If the type cannot be used as key.</exception>
    public ExpressionKeys(TypeInformation<T> type)
        : this(ExpressionKeys.SelectAllChar, type)
    {
    }

    /// <summary>Create int-based (non-nested) field position keys on a tuple type.</summary>
    /// <exception cref="InvalidProgramException">If the type is not a tuple, or if the field cannot be used
    /// as key.</exception>
    /// <exception cref="IndexOutOfRangeException">If the tuple has no field at this position.</exception>
    public ExpressionKeys(int keyPosition, TypeInformation<T> type)
        : this([keyPosition], type)
    {
    }

    /// <summary>Create int-based (non-nested) field position keys on a tuple type.</summary>
    /// <param name="keyPositions">The positions of the fields.</param>
    /// <param name="type">The type of the records.</param>
    /// <param name="allowEmpty">Whether no positions select all fields. Otherwise, they are an
    /// error.</param>
    /// <exception cref="ArgumentException">If there are no positions, but there have to be.</exception>
    /// <exception cref="InvalidProgramException">If the type is not a tuple, or if a field cannot be used
    /// as key.</exception>
    /// <exception cref="IndexOutOfRangeException">If the tuple has no field at a position.</exception>
    public ExpressionKeys(int[]? keyPositions, TypeInformation<T> type, bool allowEmpty = false)
    {
        ArgumentNullException.ThrowIfNull(type);
        ICompositeType tupleType = ExpressionKeys.GetTupleType(type);
        if (keyPositions is null or [])
        {
            if (!allowEmpty)
            {
                throw new ArgumentException("The grouping fields must not be empty.");
            }
            // use all tuple fields as key fields
            keyPositions = Enumerable.Range(0, type.Arity).ToArray();
        }
        RangeCheckFields(keyPositions, type.Arity - 1);

        // for each key position, find all (nested) field types
        string[] fieldNames = tupleType.GetFieldNames();
        foreach (int keyPosition in keyPositions)
        {
            AddKeyFields(tupleType.GetFlatFields(fieldNames[keyPosition]));
            OriginalKeyTypes.Add(tupleType.GetTypeAt(keyPosition));
        }
    }

    /// <summary>Create String-based (nested) field expression keys on a composite type.</summary>
    /// <exception cref="InvalidFieldReferenceException">If the type has no such field.</exception>
    /// <exception cref="InvalidProgramException">If the field cannot be used as key.</exception>
    public ExpressionKeys(string keyExpression, TypeInformation<T> type)
        : this([keyExpression], type)
    {
    }

    /// <summary>Create String-based (nested) field expression keys on a composite type.</summary>
    /// <exception cref="InvalidFieldReferenceException">If the type has no such field.</exception>
    /// <exception cref="InvalidProgramException">If a field cannot be used as key.</exception>
    public ExpressionKeys(string[] keyExpressions, TypeInformation<T> type)
    {
        ArgumentNullException.ThrowIfNull(keyExpressions);
        ArgumentNullException.ThrowIfNull(type);

        if (type is ICompositeType compositeType)
        {
            // extract the keys on their flat position
            foreach (string? keyExpression in keyExpressions)
            {
                string expression = RemoveWhitespace(keyExpression);
                List<FlatFieldDescriptor> flatFields = compositeType.GetFlatFields(expression);
                if (flatFields.Count == 0)
                {
                    throw new InvalidProgramException(
                        $"Unable to extract key from expression '{expression}' on key {type}");
                }
                AddKeyFields(flatFields);

                string fieldExpression = ExpressionKeys.RemoveWildcard(expression);
                OriginalKeyTypes.Add(
                    fieldExpression.Length == 0 ? type : compositeType.GetTypeAt(fieldExpression));
            }
        }
        else
        {
            CheckKeyType(type);

            // check that all key expressions are valid
            foreach (string? keyExpression in keyExpressions)
            {
                // check that full type is addressed
                if (!TupleFieldExpression.IsWildcard(RemoveWhitespace(keyExpression)))
                {
                    throw new InvalidProgramException(
                        "Field expression must be equal to '*' or '_' for non-composite types.");
                }
                // add full type as key
                KeyFields.Add(new FlatFieldDescriptor(0, type));
            }
            OriginalKeyTypes.Add(type);
        }
    }

    private static string RemoveWhitespace(string? keyExpression) =>
        keyExpression is null
            ? throw new InvalidProgramException("Expression key may not be null.")
            : JavaPrimitives.Trim(keyExpression);

    private void AddKeyFields(List<FlatFieldDescriptor> flatFields)
    {
        // check if all nested fields can be used as keys
        flatFields.ForEach(field => CheckKeyType(field.Type));
        KeyFields.AddRange(flatFields);
    }

    private static void CheckKeyType(TypeInformation type)
    {
        if (!type.IsKeyType)
        {
            throw new InvalidProgramException($"This type ({type}) cannot be used as key.");
        }
    }

    public override string ToString() => "ExpressionKeys: " + string.Join('.', KeyFields);
}

/// <summary>The members of <see cref="ExpressionKeys{T}"/> that do not depend on a key.</summary>
[Internal]
public static class ExpressionKeys
{
    public const string SelectAllChar = TupleFieldExpression.SelectAll;

    public const string SelectAllCharScala = TupleFieldExpression.SelectAllScala;

    /// <summary>Whether the records can be sorted by the field at the given position of a tuple.</summary>
    /// <exception cref="InvalidProgramException">If the type is not a tuple.</exception>
    /// <exception cref="IndexOutOfRangeException">If the tuple has no field at this position.</exception>
    public static bool IsSortKey(int fieldPos, TypeInformation type)
    {
        ICompositeType tupleType = GetTupleType(type);
        Keys.RangeCheckFields([fieldPos], type.Arity - 1);
        return tupleType.GetTypeAt(fieldPos).IsSortKeyType;
    }

    /// <summary>Whether the records can be sorted by the field that an expression refers to, or by all
    /// fields if it is a wildcard.</summary>
    /// <exception cref="InvalidFieldReferenceException">If the type has no such field.</exception>
    /// <exception cref="InvalidProgramException">If the type has no fields.</exception>
    public static bool IsSortKey(string fieldExpr, TypeInformation type)
    {
        fieldExpr = JavaPrimitives.Trim(fieldExpr);
        if (TupleFieldExpression.IsWildcard(fieldExpr))
        {
            return type.IsSortKeyType;
        }
        return type is ICompositeType compositeType
            ? compositeType.GetTypeAt(fieldExpr).IsSortKeyType
            : throw new InvalidProgramException(
                "Field expression must be equal to '*' or '_' for atomic types.");
    }

    internal static ICompositeType GetTupleType(TypeInformation type)
    {
        if (!type.IsTupleType || type is not ICompositeType tupleType)
        {
            throw new InvalidProgramException(
                $"Specifying keys via field positions is only valid for tuple data types. Type: {type}");
        }
        return type.Arity > 0
            ? tupleType
            : throw new InvalidProgramException("Tuple size must be greater than 0. Size: 0");
    }

    /// <summary>
    /// Returns the expression for the field whose nested fields are selected: <c>Customer</c> for
    /// <c>Customer.*</c>, and an empty one for <c>*</c>. An expression without a wildcard stays as it is.
    ///
    /// <para>PORT NOTE: for a field whose name ends with an underscore, such as <c>a_</c>, Java takes the
    /// underscore for a wildcard. It returns the type of the field <c>a</c>, or fails if there is
    /// none.</para>
    /// </summary>
    internal static string RemoveWildcard(string expression)
    {
        int dot = expression.LastIndexOf('.');
        return TupleFieldExpression.IsWildcard(expression[(dot + 1)..])
            ? expression[..Math.Max(dot, 0)]
            : expression;
    }
}
