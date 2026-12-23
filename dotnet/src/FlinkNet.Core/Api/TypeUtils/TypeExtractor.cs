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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Types;
using Tuple = FlinkNet.Api.Tuples.Tuple;
using Tuple0 = FlinkNet.Api.Tuples.Tuple0;

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// A utility for reflection analysis on types, to create their type information. It supports basic
/// types, <see cref="IValue"/> types, and tuples of supported types.
///
/// <para>PORT NOTE: Java uses Kryo for every type that it does not know. Kryo is a Java library
/// without a .NET counterpart, so these types are an error here. For now, this includes POJOs,
/// arrays, enums and collections, whose type information is not ported yet.</para>
///
/// <para>PORT NOTE: Java's generic types are erased at runtime, so most of Java's class works out
/// the types that a function returns. In .NET, the type is all that is needed, also for a generic
/// type. <see cref="CreateTypeInfo(Type)"/> therefore stands in for <c>getForClass</c>, too.</para>
/// </summary>
[Public]
public static class TypeExtractor
{
    private const string TupleWithoutGenerics = "Tuple needs to be parameterized by using generics.";

    /// <inheritdoc cref="CreateTypeInfo(Type)"/>
    /// <typeparam name="T">The type.</typeparam>
    public static TypeInformation<T> CreateTypeInfo<T>() => (TypeInformation<T>)CreateTypeInfo(typeof(T));

    /// <summary>Creates the type information of a type.</summary>
    /// <param name="t">The type.</param>
    /// <returns>The type information, which is a <see cref="TypeInformation{T}"/> for the
    /// type.</returns>
    /// <exception cref="InvalidTypesException">If the type, or the type of one of its fields, is not
    /// supported.</exception>
    public static TypeInformation CreateTypeInfo(Type t)
    {
        ArgumentNullException.ThrowIfNull(t);
        return CreateTypeInfo(new Position(t));
    }

    /// <summary>
    /// Creates the type information of the type of an object.
    ///
    /// <para>PORT NOTE: Java takes the types of a tuple's fields from their values, which must not be
    /// null. In .NET, the type of the tuple contains them.</para>
    /// </summary>
    /// <param name="value">The object.</param>
    /// <returns>The type information, which is a <see cref="TypeInformation{T}"/> for the type of the
    /// object.</returns>
    /// <exception cref="InvalidTypesException">If the type of the object is not
    /// supported.</exception>
    public static TypeInformation GetForObject(object value)
    {
        ArgumentNullException.ThrowIfNull(value);
        return CreateTypeInfo(value.GetType());
    }

    private static TypeInformation CreateTypeInfo(Position position)
    {
        Type t = position.Type;

        if (t.ContainsGenericParameters)
        {
            throw position.CreateException(
                typeof(Tuple).IsAssignableFrom(t)
                    ? TupleWithoutGenerics
                    : "Its generic parameters are not specified.");
        }

        // PORT NOTE: Java fails with a StackOverflowError, which would end the process in .NET
        if (position.IsNestedInSameType)
        {
            throw position.CreateException("The type contains itself.");
        }

        if (typeof(Tuple).IsAssignableFrom(t))
        {
            return CreateTupleTypeInfo(position);
        }
        if (BasicTypeInfo.GetInfoFor(t) is { } basicTypeInfo)
        {
            return basicTypeInfo;
        }
        if (typeof(IValue).IsAssignableFrom(t))
        {
            CheckForInstantiation(position);
            return ValueTypeInfo.GetValueTypeInfo(t);
        }

        throw position.CreateException(
            Nullable.GetUnderlyingType(t) is { } underlyingType
                ? $"Only a field of a tuple can be nullable. Use '{underlyingType}' instead."
                : "Only basic types such as int and string, IValue types and tuples are supported.");
    }

    private static TypeInformation CreateTupleTypeInfo(Position position)
    {
        Type t = position.Type;
        if (t == typeof(Tuple))
        {
            throw position.CreateException(
                "Usage of class Tuple as a type is not allowed. "
                    + "Use a concrete subclass (e.g. Tuple1, Tuple2, etc.) instead.");
        }
        CheckForInstantiation(position);

        // the generic parameters of the immediate child of Tuple are the types of the fields
        Type immediateChild = t;
        while (immediateChild.BaseType != typeof(Tuple))
        {
            immediateChild = immediateChild.BaseType!;
        }
        if (!immediateChild.IsGenericType && immediateChild != typeof(Tuple0))
        {
            throw position.CreateException(TupleWithoutGenerics);
        }
        Type[] fieldTypes = immediateChild.GetGenericArguments();

        if (FindAdditionalMember(t, fieldTypes.Length) is { } member)
        {
            throw position.CreateException(
                $"The class adds '{member.Name}' to the fields of the tuple, and its value would get"
                    + " lost. Exclude it with [NonSerialized] or [field: NonSerialized].");
        }

        // a field of type int? has the type information of int, as Java's Integer, which can be null
        TypeInformation[] fieldTypeInfos = fieldTypes
            .Select((type, pos) => CreateTypeInfo(
                new Position(Nullable.GetUnderlyingType(type) ?? type, "F" + pos, position)))
            .ToArray();
        try
        {
            return (TypeInformation)Activator.CreateInstance(
                typeof(TupleTypeInfo<>).MakeGenericType(t),
                BindingFlags.CreateInstance | BindingFlags.DoNotWrapExceptions,
                binder: null,
                [fieldTypeInfos],
                culture: null)!;
        }
        catch (ArgumentException e)
        {
            // a custom child of Tuple whose fields do not have the types of its generic parameters
            throw position.CreateException(e.Message);
        }
    }

    /// <summary>
    /// Returns a public member with data that is not a field of the tuple, or null if there is none.
    ///
    /// <para>PORT NOTE: Java only considers public fields. In C#, auto-implemented properties are
    /// the usual way to declare public data. Java's <c>transient</c> is <c>[NonSerialized]</c>. In
    /// Java, a class with such a member is a POJO.</para>
    /// </summary>
    private static MemberInfo? FindAdditionalMember(Type tupleType, int arity)
    {
        IEnumerable<MemberInfo> fields = tupleType.GetFields(BindingFlags.Public | BindingFlags.Instance)
            .Except(Enumerable.Range(0, arity).Select(pos => tupleType.GetField("F" + pos)!))
            .Where(field => !field.IsDefined(typeof(NonSerializedAttribute)));

        IEnumerable<MemberInfo> properties = tupleType
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(property => property.Name != nameof(Tuple.Arity))
            .Where(property => property.DeclaringType!
                .GetField($"<{property.Name}>k__BackingField", BindingFlags.NonPublic | BindingFlags.Instance)
                ?.IsDefined(typeof(NonSerializedAttribute)) == false);

        return fields.Concat(properties).FirstOrDefault();
    }

    /// <summary>
    /// Checks that serializers can create objects of the type.
    ///
    /// <para>PORT NOTE: Java does not check this. Its serializers write such objects, and only fail
    /// when they read them.</para>
    /// </summary>
    private static void CheckForInstantiation(Position position)
    {
        Type t = position.Type;
        if (!t.IsClass || t.IsAbstract || t.GetConstructor(Type.EmptyTypes) == null)
        {
            throw position.CreateException(
                "The type has to be a class with a public parameterless constructor, and it must not be"
                    + " abstract.");
        }
    }

    // --------------------------------------------------------------------------------------------

    /// <summary>A type to create type information for, and its position in the type that type
    /// information was requested for.</summary>
    /// <param name="Type">The type.</param>
    /// <param name="Name">The name of the field that has this type.</param>
    /// <param name="Parent">The type with this field, or null for the requested type.</param>
    private sealed record Position(Type Type, string Name = "", Position? Parent = null)
    {
        public bool IsNestedInSameType => Ancestors.Any(ancestor => ancestor.Type == Type);

        private IEnumerable<Position> Ancestors
        {
            get
            {
                for (Position? ancestor = Parent; ancestor != null; ancestor = ancestor.Parent)
                {
                    yield return ancestor;
                }
            }
        }

        public InvalidTypesException CreateException(string reason)
        {
            string field = "";
            if (Parent != null)
            {
                IEnumerable<string> path =
                    Ancestors.SkipLast(1).Reverse().Append(this).Select(position => position.Name);
                field = $" of field {string.Join(".", path)} in '{Ancestors.Last().Type}'";
            }
            return new InvalidTypesException(
                $"Cannot create type information for type '{Type}'{field}: {reason}");
        }
    }
}
