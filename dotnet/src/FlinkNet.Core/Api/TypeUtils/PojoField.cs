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
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.TypeUtils.Runtime;

namespace FlinkNet.Api.TypeUtils;

/// <summary>Represent a field definition for <see cref="PojoTypeInfo{T}"/> type of
/// objects.</summary>
[Internal]
public sealed class PojoField
{
    /// <summary>Creates a field definition.</summary>
    /// <param name="field">The field. For a property, this is the field with its value, see
    /// <see cref="TypeExtractor.GetDeclaredField"/>.</param>
    /// <param name="typeInformation">The type information of the field.</param>
    public PojoField(FieldInfo field, TypeInformation typeInformation)
    {
        ArgumentNullException.ThrowIfNull(field);
        ArgumentNullException.ThrowIfNull(typeInformation);

        // the FieldInfo that a subclass returns is not equal to that of the declaring class
        Field = FieldInfo.GetFieldFromHandle(field.FieldHandle, field.DeclaringType!.TypeHandle);
        Name = PojoFieldUtils.GetName(field);
        TypeInformation = typeInformation.WithoutConversion;
    }

    public FieldInfo Field { get; }

    /// <summary>The name of the field or, if the field holds the value of a property, that of the
    /// property.</summary>
    public string Name { get; }

    public TypeInformation TypeInformation { get; }

    public override string ToString() => $"PojoField {Field.DeclaringType}.{Name} ({TypeInformation})";

    public override bool Equals(object? obj) =>
        obj is PojoField other && TypeInformation.Equals(other.TypeInformation) && Field == other.Field;

    public override int GetHashCode() => HashCode.Combine(Field, TypeInformation);
}
