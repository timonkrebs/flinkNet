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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;

namespace FlinkNet.Api.Common.Operators;

/// <summary>
/// The key by which records are grouped or sorted. It consists of one or more fields of the records (see
/// <see cref="ExpressionKeys{T}"/>), or a function computes it (see
/// <see cref="SelectorFunctionKeys{T, TKey}"/>).
///
/// <para>PORT NOTE: has the members that do not depend on the type of the records, and stands in for
/// Java's wildcard <c>Keys&lt;?&gt;</c>.</para>
/// </summary>
[Internal]
public abstract class Keys
{
    private protected Keys()
    {
    }

    /// <summary>The key fields. A field with a composite type is replaced by the fields inside
    /// it.</summary>
    private protected List<FlatFieldDescriptor> KeyFields { get; } = [];

    /// <summary>The types that were selected as the key, including composite types.</summary>
    private protected List<TypeInformation> OriginalKeyTypes { get; } = [];

    /// <summary>The type of the key that a custom partitioner receives, if there is one key
    /// field.</summary>
    private protected virtual TypeInformation PartitionKeyType => KeyFields[0].Type;

    public int NumberOfKeyFields => KeyFields.Count;

    public bool IsEmpty => NumberOfKeyFields == 0;

    /// <summary>Returns the positions of the key fields. Nested fields count as fields of their own, see
    /// <see cref="TypeInformation.TotalFields"/>.</summary>
    public int[] ComputeLogicalKeyPositions() => KeyFields.Select(field => field.Position).ToArray();

    /// <summary>Returns the types of the key fields, in the order of
    /// <see cref="ComputeLogicalKeyPositions"/>.</summary>
    public TypeInformation[] GetKeyFieldTypes() => KeyFields.Select(field => field.Type).ToArray();

    /// <summary>Returns the types that were selected as the key. Unlike for
    /// <see cref="GetKeyFieldTypes"/>, a composite type is not replaced by those of its fields.</summary>
    public TypeInformation[] GetOriginalKeyFieldTypes() => OriginalKeyTypes.ToArray();

    /// <summary>Checks that this key can be used with a custom partitioner.</summary>
    /// <typeparam name="TPartition">The type of the keys that the partitioner takes.</typeparam>
    /// <param name="partitioner">The partitioner. Only its type matters.</param>
    /// <param name="typeInfo">The type information of <typeparamref name="TPartition"/>, or null to extract
    /// it.</param>
    /// <exception cref="InvalidProgramException">If this key does not have exactly one field, or if the
    /// partitioner takes keys of another type.</exception>
    public void ValidateCustomPartitioner<TPartition>(
        IPartitioner<TPartition>? partitioner, TypeInformation<TPartition>? typeInfo)
    {
        if (NumberOfKeyFields != 1)
        {
            throw new InvalidProgramException(
                "Custom partitioners can only be used with keys that have one key field.");
        }

        TypeInformation? partitionerType = typeInfo?.WithoutConversion ?? ExtractType<TPartition>();
        // only check if type is known
        if (partitionerType is not null && !PartitionKeyType.Equals(partitionerType))
        {
            throw new InvalidProgramException(
                "The partitioner is incompatible with the key type. "
                    + $"Partitioner type: {partitionerType} , key type: {PartitionKeyType}");
        }
    }

    private static TypeInformation? ExtractType<TPartition>()
    {
        try
        {
            Type type = typeof(TPartition);
            return TypeExtractor.CreateTypeInfo(Nullable.GetUnderlyingType(type) ?? type);
        }
        catch (Exception)
        {
            // best effort check, so we ignore exceptions
            return null;
        }
    }

    /// <summary>Check if two sets of keys are compatible to each other (matching types, key
    /// counts).</summary>
    /// <returns>True.</returns>
    /// <exception cref="IncompatibleKeysException">If they are not compatible.</exception>
    public bool AreCompatible(Keys other)
    {
        ArgumentNullException.ThrowIfNull(other);
        TypeInformation[] thisKeyFieldTypes = GetKeyFieldTypes();
        TypeInformation[] otherKeyFieldTypes = other.GetKeyFieldTypes();

        if (thisKeyFieldTypes.Length != otherKeyFieldTypes.Length)
        {
            throw new IncompatibleKeysException(IncompatibleKeysException.SizeMismatchMessage);
        }
        for (int i = 0; i < thisKeyFieldTypes.Length; i++)
        {
            if (!thisKeyFieldTypes[i].Equals(otherKeyFieldTypes[i]))
            {
                throw new IncompatibleKeysException(thisKeyFieldTypes[i], otherKeyFieldTypes[i]);
            }
        }
        return true;
    }

    internal static void RangeCheckFields(int[] fields, int maxAllowedField)
    {
        foreach (int field in fields)
        {
            if (field < 0 || field > maxAllowedField)
            {
                throw new IndexOutOfRangeException("Tuple position is out of range: " + field);
            }
        }
    }
}

/// <inheritdoc/>
/// <typeparam name="T">The type of the records.</typeparam>
[Internal]
public abstract class Keys<T> : Keys
{
    private protected Keys()
    {
    }
}
