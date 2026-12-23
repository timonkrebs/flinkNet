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
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Utility class for the fields of POJOs.
///
/// <para>PORT NOTE: a field of a Java POJO is public, or it has a getter and a setter. In C#, a
/// property takes the place of a private field with these methods, so the name of the property is the
/// name of the field. The property can be auto-implemented, or it can use a field that has the same
/// name and type. As between a Java field and its getter, case and underscores do not matter:
/// <c>Count</c> can use <c>_count</c>. Unlike in Java, both have to be in the same class.</para>
/// </summary>
[Internal]
internal static class PojoFieldUtils
{
    private const BindingFlags DeclaredMembers =
        BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly;

    /// <summary>Returns the name by which the rest of Flink knows a field: that of its property, if it
    /// has one.</summary>
    public static string GetName(FieldInfo field) => GetProperty(field)?.Name ?? field.Name;

    /// <summary>Returns the property that a field which is not public belongs to, or null if there is
    /// none.</summary>
    public static PropertyInfo? GetProperty(FieldInfo field)
    {
        if (field.IsPublic)
        {
            return null;
        }
        Type declaringType = field.DeclaringType!;
        PropertyInfo[] properties = declaringType.GetProperties(DeclaredMembers);
        return Array.Find(properties, property => GetBackingFieldName(property) == field.Name)
            ?? Array.Find(
                properties,
                property => property.PropertyType == field.FieldType
                    && property.GetIndexParameters().Length == 0
                    && RemoveUnderscores(property).Equals(
                        RemoveUnderscores(field), StringComparison.OrdinalIgnoreCase)
                    && declaringType.GetField(GetBackingFieldName(property), DeclaredMembers) is null);
    }

    /// <summary>The name that the C# compiler gives the field of an auto-implemented property.</summary>
    private static string GetBackingFieldName(PropertyInfo property) => $"<{property.Name}>k__BackingField";

    private static string RemoveUnderscores(MemberInfo member) => member.Name.Replace("_", "");

    /// <summary>
    /// Returns the constructor that creates the objects of a POJO: the one without parameters or, for a
    /// record, the one that sets the most fields. Returns null if there is none, or if the class is
    /// abstract.
    ///
    /// <para>PORT NOTE: a Java record always has a constructor with all of its fields. A C# record can
    /// have more fields, or no such constructor at all.</para>
    /// </summary>
    public static ConstructorInfo? GetConstructor(Type pojoType)
    {
        if (pojoType.IsAbstract)
        {
            return null;
        }
        if (!TypeExtractor.IsRecord(pojoType))
        {
            return pojoType.GetConstructor(Type.EmptyTypes);
        }
        List<FieldInfo> fields = TypeExtractor.GetAllDeclaredFields(pojoType, ignoreDuplicates: true);
        return pojoType.GetConstructors()
            .Where(constructor => constructor.GetParameters()
                .All(parameter => fields.Exists(field => IsSetBy(field, parameter))))
            .MaxBy(constructor => constructor.GetParameters().Length);
    }

    /// <summary>Whether a parameter of a record's constructor sets a field.</summary>
    public static bool IsSetBy(FieldInfo field, ParameterInfo parameter) =>
        parameter.ParameterType == field.FieldType && parameter.Name == GetName(field);

    public static bool CanBeNull(Type type) =>
        !type.IsValueType || Nullable.GetUnderlyingType(type) is not null;

    // --------------------------------------------------------------------------------------------

    /// <summary>Writes a field to the given output view: the name of its declaring class and its own
    /// name.</summary>
    /// <param name="output">the output view to write to.</param>
    /// <param name="field">the field to write.</param>
    public static void WriteField(IDataOutputView output, FieldInfo field)
    {
        InstantiationUtil.WriteTypeName(output, field.DeclaringType!);
        output.WriteUTF(GetName(field));
    }

    /// <summary>
    /// Reads a field that <see cref="WriteField"/> has written.
    ///
    /// <para>PORT NOTE: Java looks for the field in the class that declared it, and in its base classes.
    /// If the field has moved to a subclass, or if the class has another name now, its value gets lost.
    /// Since the names of the fields are unique in a POJO, the port finds the field in any
    /// class.</para>
    /// </summary>
    /// <param name="input">the input view to read from.</param>
    /// <param name="pojoType">the class of the POJO.</param>
    /// <returns>the field, or null if the POJO no longer has it.</returns>
    public static FieldInfo? ReadField(IDataInputView input, Type pojoType)
    {
        // the declaring class
        input.ReadUTF();
        return TypeExtractor.GetDeclaredField(pojoType, input.ReadUTF());
    }

    /// <summary>Creates the exception for a null that a field cannot hold. The field was nullable when
    /// the POJO was written.</summary>
    public static IOException CreateNullException(FieldInfo field) =>
        new($"The serialized POJO contains null for the field '{GetName(field)}' of {field.DeclaringType},"
            + $" which has the non-nullable type {field.FieldType}. Use a nullable type instead.");
}
