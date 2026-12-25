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
using FlinkNet.Annotations;
using FlinkNet.Types;

namespace FlinkNet.Api.Common.Serialization;

/// <summary>
/// Serialization schema that extracts a specific field from a <see cref="Row"/> and returns it as a byte
/// array.
///
/// <para>The field is required to be of type <c>byte[]</c>. This schema is particularly useful when using
/// Flink with Kafka, where you may want to use one Row field as the message key and another as the value
/// and perform the conversion to bytes explicitly in user code.</para>
/// </summary>
[PublicEvolving]
public class RowFieldExtractorSchema : ISerializationSchema<Row>
{
    /// <summary>Creates a new RowFieldExtractorSchema that extracts the field at the specified
    /// index.</summary>
    /// <param name="fieldIndex">the zero-based index of the field to extract</param>
    /// <exception cref="ArgumentException">if fieldIndex is negative</exception>
    public RowFieldExtractorSchema(int fieldIndex)
    {
        if (fieldIndex < 0)
        {
            throw new ArgumentException(string.Create(
                CultureInfo.InvariantCulture, $"Field index must be non-negative, got: {fieldIndex}"));
        }
        FieldIndex = fieldIndex;
    }

    /// <summary>The index of the field to extract from the Row.</summary>
    internal int FieldIndex { get; }

    /// <inheritdoc/>
    public virtual void Open(SerializationSchema.IInitializationContext context)
    {
    }

    /// <summary>Returns the field of the given row.</summary>
    /// <param name="element">The row. If it is null, or if its field is null, the result is empty.</param>
    /// <exception cref="ArgumentException">If the row does not have the field, or if it is not a byte
    /// array.</exception>
    public virtual byte[] Serialize(Row? element)
    {
        if (element is null)
        {
            return [];
        }
        if (FieldIndex >= element.Arity)
        {
            throw new ArgumentException(
                $"Cannot access field {FieldIndex} in Row with arity {element.Arity}");
        }
        return element.GetField(FieldIndex) switch
        {
            null => [],
            byte[] bytes => bytes,
            object field => throw new ArgumentException(
                $"Field at index {FieldIndex} must be of type byte[], but was {field.GetType()}"),
        };
    }

    public override bool Equals(object? obj) =>
        obj is not null
            && GetType() == obj.GetType()
            && FieldIndex == ((RowFieldExtractorSchema)obj).FieldIndex;

    public override int GetHashCode() => FieldIndex;
}
