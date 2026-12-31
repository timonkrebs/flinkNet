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

using System.Collections;
using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Numerics;
using System.Reflection;
using System.Runtime.InteropServices;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Util;

/// <summary>
/// Compares values by their content. Their hash codes only depend on the content, too, so they are the same
/// in every process.
///
/// <para>PORT NOTE: has no counterpart in Java, where the <c>hashCode</c> of a key decides which instance of
/// an operator processes it, and which state belongs to it after a restart. In .NET, the hash code of a
/// string differs from process to process, and so does that of every record that contains one.</para>
///
/// <list type="bullet">
/// <item><description>For all types that Java has as well, such as strings, numbers, dates and tuples, the
/// hash codes are those of Java. The only exception are rows with arrays of a primitive type, see
/// <see cref="RowUtils.DeepHashCode"/>.</description></item>
/// <item><description>The content of a class or struct are its fields, except for those with
/// <c>[NonSerialized]</c>. If the class has its own <c>Equals</c>, that one is not used: it could ignore the
/// case of a string, for example, which its hash code would not. In Java, state in RocksDB does not use
/// <c>equals</c> either.</description></item>
/// <item><description>For a class that has its own serializer, from a <see cref="TypeInfoFactory{T}"/> or as
/// an <see cref="IValue"/>, the content is what this serializer writes.</description></item>
/// <item><description>The type that a collection is declared as decides how it is compared, since its
/// serializer depends on it, too: an <see cref="IEnumerable{T}"/> is a list, for example. The declared types
/// of the fields of a row are not known, so the class of the value decides there.</description></item>
/// <item><description>The hash code of an enum constant is that of its name, since saved state knows it by
/// this name. In Java, enums cannot be keys.</description></item>
/// </list>
/// </summary>
internal abstract class ContentEqualityComparer
{
    /// <summary>The comparers of the types whose hash codes are those of Java.</summary>
    private static readonly Dictionary<Type, ContentEqualityComparer> BasicComparers = new()
    {
        [typeof(string)] = new HashFunctionComparer<string>(JavaPrimitives.HashCode),
        [typeof(bool)] = new HashFunctionComparer<bool>(JavaPrimitives.HashCode),
        [typeof(char)] = new HashFunctionComparer<char>(value => value),
        [typeof(sbyte)] = new HashFunctionComparer<sbyte>(value => value),
        [typeof(byte)] = new HashFunctionComparer<byte>(value => value),
        [typeof(short)] = new HashFunctionComparer<short>(value => value),
        [typeof(ushort)] = new HashFunctionComparer<ushort>(value => value),
        [typeof(int)] = new HashFunctionComparer<int>(value => value),
        [typeof(uint)] = new HashFunctionComparer<uint>(value => (int)value),
        [typeof(long)] = new HashFunctionComparer<long>(JavaPrimitives.HashCode),
        [typeof(ulong)] = new HashFunctionComparer<ulong>(value => JavaPrimitives.HashCode((long)value)),
        [typeof(float)] = new HashFunctionComparer<float>(JavaPrimitives.HashCode),
        [typeof(double)] = new HashFunctionComparer<double>(JavaPrimitives.HashCode),
        [typeof(decimal)] = new HashFunctionComparer<decimal>(JavaPrimitives.HashCode),
        [typeof(BigInteger)] = new HashFunctionComparer<BigInteger>(JavaPrimitives.HashCode),
        [typeof(DateOnly)] = new HashFunctionComparer<DateOnly>(JavaPrimitives.HashCode),
        [typeof(TimeOnly)] = new HashFunctionComparer<TimeOnly>(JavaPrimitives.HashCode),
        [typeof(DateTime)] = new HashFunctionComparer<DateTime>(JavaPrimitives.HashCode),
        [typeof(DateTimeOffset)] = new HashFunctionComparer<DateTimeOffset>(JavaPrimitives.HashCode),
        [typeof(TimeSpan)] = new HashFunctionComparer<TimeSpan>(JavaPrimitives.HashCode),
        [typeof(Guid)] = new HashFunctionComparer<Guid>(JavaPrimitives.HashCode),
    };

    /// <summary>The comparers of the values that have exactly the given type, not a subclass.</summary>
    private static readonly ConcurrentDictionary<Type, ContentEqualityComparer> ExactComparers = new();

    private protected abstract bool ObjectEquals(object first, object second);

    private protected abstract int GetObjectHashCode(object value);

    /// <summary>Creates the comparer for values that are declared as the given type.</summary>
    private protected static ContentEqualityComparer Create(Type type) =>
        CreateCollectionComparer(type)
            // an object can belong to a subclass
            ?? (type.IsValueType || type.IsSealed
                ? GetExactComparer(type)
                : Instantiate(typeof(SubclassComparer<>), [type]));

    /// <summary>Creates the comparer for a type that is serialized as a list, a set or a dictionary. Returns
    /// null for other types.</summary>
    private static ContentEqualityComparer? CreateCollectionComparer(Type type)
    {
        Type serializedType = type.IsSZArray
            ? typeof(IList<>).MakeGenericType(type.GetElementType()!)
            : TypeConversion.GetSerializedType(type);
        Type? definition = serializedType.IsGenericType ? serializedType.GetGenericTypeDefinition() : null;
        Type? comparer =
            definition == typeof(IList<>) ? typeof(ListComparer<,>)
            : definition == typeof(ISet<>) ? typeof(SetComparer<,>)
            : definition == typeof(IDictionary<,>) ? typeof(DictionaryComparer<,,>)
            : null;
        if (comparer is null)
        {
            return null;
        }
        // a factory can also be registered for a type of .NET
        return TypeExtractor.GetTypeWithFactory(type) is { } typeWithFactory
            ? Instantiate(typeof(SerializedContentComparer<,>), [type, typeWithFactory])
            : Instantiate(comparer, [type, .. serializedType.GetGenericArguments()]);
    }

    private static ContentEqualityComparer GetExactComparer(Type type) =>
        BasicComparers.GetValueOrDefault(type) ?? ExactComparers.GetOrAdd(type, CreateExactComparer);

    private static ContentEqualityComparer CreateExactComparer(Type type)
    {
        if (Nullable.GetUnderlyingType(type) is { } underlyingType)
        {
            return Instantiate(typeof(NullableComparer<>), [underlyingType]);
        }
        if (type.IsEnum)
        {
            return Instantiate(typeof(EnumComparer<>), [type]);
        }
        if (type.IsGenericType && type.DeclaringType == typeof(Either<,>))
        {
            return Instantiate(typeof(EitherComparer<,,>), [type, .. type.GetGenericArguments()]);
        }
        if (TypeExtractor.GetTypeWithFactory(type) is { } serializedType)
        {
            return Instantiate(typeof(SerializedContentComparer<,>), [type, serializedType]);
        }
        if (typeof(IValue).IsAssignableFrom(type))
        {
            // the hash codes of Flink's own values are those of Java
            Type definition = type.Assembly == typeof(IValue).Assembly
                ? typeof(OwnEqualityComparer<>)
                : typeof(ValueContentComparer<>);
            return Instantiate(definition, [type]);
        }
        if (type == typeof(Row))
        {
            return new RowComparer();
        }
        // the type that the elements are declared as is not known here
        if (typeof(IDictionary).IsAssignableFrom(type))
        {
            return Instantiate(typeof(DictionaryComparer<,,>), [type, typeof(object), typeof(object)]);
        }
        if (JavaPrimitives.IsSetType(type))
        {
            return Instantiate(typeof(SetComparer<,>), [type, typeof(object)]);
        }
        if (typeof(IList).IsAssignableFrom(type))
        {
            return Instantiate(typeof(ListComparer<,>), [type, typeof(object)]);
        }
        return Instantiate(typeof(FieldsComparer<>), [type]);
    }

    private static ContentEqualityComparer Instantiate(Type definition, Type[] typeArguments) =>
        (ContentEqualityComparer)Activator.CreateInstance(
            definition.MakeGenericType(typeArguments),
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.DoNotWrapExceptions,
            binder: null,
            args: null,
            culture: null)!;

    // --------------------------------------------------------------------------------------------

    /// <summary>For the types whose <c>Equals</c> compares the content, but whose hash code has to be
    /// computed with another function.</summary>
    private sealed class HashFunctionComparer<T>(Func<T, int> hash) : ContentEqualityComparer<T>
    {
        // for float and double, -0.0 has another hash code than 0.0
        private static readonly IEqualityComparer<T> Comparer = JavaEqualityComparer<T>.Default;

        public override bool Equals(T? x, T? y) => Comparer.Equals(x, y);

        public override int GetHashCode(T? value) => value is null ? 0 : hash(value);
    }

    /// <summary>For the types whose own methods only depend on the content.</summary>
    private sealed class OwnEqualityComparer<T> : ContentEqualityComparer<T>
    {
        public override bool Equals(T? x, T? y) => EqualityComparer<T>.Default.Equals(x, y);

        public override int GetHashCode(T? value) => value?.GetHashCode() ?? 0;
    }

    private sealed class EnumComparer<T> : ContentEqualityComparer<T>
        where T : struct, Enum
    {
        private static readonly Dictionary<T, int> Hashes = Enum.GetValues<T>()
            .Distinct()
            .ToDictionary(value => value, value => JavaPrimitives.HashCode(Enum.GetName(value)!));

        public override bool Equals(T x, T y) => EqualityComparer<T>.Default.Equals(x, y);

        // a combination of flags has no name; it cannot be saved either
        public override int GetHashCode(T value) =>
            Hashes.TryGetValue(value, out int hash) ? hash : value.GetHashCode();
    }

    private sealed class NullableComparer<T> : ContentEqualityComparer<T?>
        where T : struct
    {
        private static readonly ContentEqualityComparer<T> Comparer = ContentEqualityComparer<T>.Default;

        public override bool Equals(T? x, T? y) =>
            x.HasValue ? y.HasValue && Comparer.Equals(x.Value, y.Value) : !y.HasValue;

        public override int GetHashCode(T? value) => value.HasValue ? Comparer.GetHashCode(value.Value) : 0;
    }

    /// <summary>For the types whose values can belong to a subclass.</summary>
    private sealed class SubclassComparer<T> : ContentEqualityComparer<T>
        where T : class
    {
        // the comparer for the class itself, unless it is abstract
        private ContentEqualityComparer<T>? _exactComparer;

        public override bool Equals(T? x, T? y)
        {
            if (ReferenceEquals(x, y))
            {
                return true;
            }
            if (x is null || y is null)
            {
                return false;
            }
            return x.GetType() == typeof(T) && y.GetType() == typeof(T)
                ? ExactComparer.Equals(x, y)
                : GetExactComparer(x.GetType()).ObjectEquals(x, y);
        }

        public override int GetHashCode(T? value)
        {
            if (value is null)
            {
                return 0;
            }
            return value.GetType() == typeof(T)
                ? ExactComparer.GetHashCode(value)
                : GetExactComparer(value.GetType()).GetObjectHashCode(value);
        }

        private ContentEqualityComparer<T> ExactComparer =>
            _exactComparer ??= (ContentEqualityComparer<T>)GetExactComparer(typeof(T));
    }

    /// <summary>For tuples, records and other classes and structs with public data.</summary>
    private sealed class FieldsComparer<T> : ContentEqualityComparer<T>
    {
        private readonly Func<T, T, bool> _equals;

        private readonly Func<T, int> _hash;

        /// <exception cref="InvalidTypesException">If the content of the type is not known.</exception>
        public FieldsComparer()
        {
            // the order does not depend on the source code; for a tuple, it is F0, F1, ..., F10
            FieldInfo[] fields = TypeExtractor.GetAllDeclaredFields(typeof(T), ignoreDuplicates: false)
                .OrderBy(field => PojoFieldUtils.GetName(field).Length)
                .ThenBy(PojoFieldUtils.GetName, StringComparer.Ordinal)
                .ToArray();
            if (Array.Find(fields, field => !field.IsPublic && PojoFieldUtils.GetProperty(field) is null)
                is { } hiddenField)
            {
                throw new InvalidTypesException(
                    $"The type '{typeof(T)}' cannot be used in a key, since Flink does not know its content: "
                        + $"the field '{hiddenField.Name}' is neither public nor that of a property. Use a "
                        + "basic type, a tuple or a record instead, exclude the field with [NonSerialized] "
                        + "or register a TypeInfoFactory for the type.");
            }

            ParameterExpression x = Expression.Parameter(typeof(T));
            ParameterExpression y = Expression.Parameter(typeof(T));
            Expression equals = Expression.Constant(true);
            Expression hash = Expression.Constant(0);
            foreach (FieldInfo field in fields)
            {
                Type comparerType = typeof(ContentEqualityComparer<>).MakeGenericType(field.FieldType);
                // looked up when the functions run, since a class can have a field of its own type
                Expression comparer = Expression.Property(
                    null, comparerType, nameof(ContentEqualityComparer<object>.Default));
                equals = Expression.AndAlso(
                    equals,
                    Expression.Call(
                        comparer,
                        comparerType.GetMethod(nameof(Equals), [field.FieldType, field.FieldType])!,
                        Expression.Field(x, field),
                        Expression.Field(y, field)));
                hash = Expression.Add(
                    Expression.Multiply(hash, Expression.Constant(31)),
                    Expression.Call(
                        comparer,
                        comparerType.GetMethod(nameof(GetHashCode), [field.FieldType])!,
                        Expression.Field(x, field)));
            }
            _equals = Expression.Lambda<Func<T, T, bool>>(equals, x, y).Compile();
            _hash = Expression.Lambda<Func<T, int>>(hash, x).Compile();
        }

        public override bool Equals(T? x, T? y)
        {
            if (x is null || y is null)
            {
                return x is null && y is null;
            }
            // the other object can belong to another class
            return (typeof(T).IsValueType || x.GetType() == y.GetType()) && _equals(x, y);
        }

        public override int GetHashCode(T? value) => value is null ? 0 : _hash(value);
    }

    private sealed class RowComparer : ContentEqualityComparer<Row>
    {
        public override bool Equals(Row? x, Row? y) =>
            x is null ? y is null : x.EqualsWith(y, ContentEqualityComparer<object?>.Default);

        /// <inheritdoc/>
        /// <remarks>PORT NOTE: in Java, the state of a row that only has names is not found any more after it
        /// has been restored.</remarks>
        /// <exception cref="InvalidProgramException">If the row only has names. After it has been restored,
        /// it also has positions, and therefore another hash code.</exception>
        public override int GetHashCode(Row? value)
        {
            if (value?.GetFieldNames(includeNamedPositions: false) is not null)
            {
                throw new InvalidProgramException(
                    "A row that was created with Row.WithNames() cannot be used in a key, since it would "
                        + "have another hash code after it has been restored. Use Row.Of() or "
                        + "Row.WithPositions() instead.");
            }
            return value?.GetHashCodeWith(ContentEqualityComparer<object?>.Default) ?? 0;
        }
    }

    /// <summary>For a left or a right value.</summary>
    private sealed class EitherComparer<T, TLeft, TRight> : ContentEqualityComparer<T>
        where T : Either<TLeft, TRight>
    {
        public override bool Equals(T? x, T? y)
        {
            if (x is null || y is null)
            {
                return x is null && y is null;
            }
            return x.IsLeft
                ? ContentEqualityComparer<TLeft>.Default.Equals(x.GetLeft(), y.GetLeft())
                : ContentEqualityComparer<TRight>.Default.Equals(x.GetRight(), y.GetRight());
        }

        public override int GetHashCode(T? value) =>
            value is null ? 0
                : value.IsLeft ? ContentEqualityComparer<TLeft>.Default.GetHashCode(value.GetLeft())
                : ContentEqualityComparer<TRight>.Default.GetHashCode(value.GetRight());
    }

    /// <summary>For arrays, lists, sets and dictionaries. Two collections of different classes can be equal,
    /// since a serializer does not keep the class. The hash codes are computed like in Java.</summary>
    private abstract class CollectionComparer<T> : ContentEqualityComparer<T>
    {
        public override bool Equals(T? x, T? y) =>
            ReferenceEquals(x, y) || (x is not null && y is not null && ContentEquals(x, y));

        private protected override bool ObjectEquals(object first, object second) =>
            IsSameKind(second) && ContentEquals(first, second);

        /// <summary>Whether an object of another class is a list, a set or a dictionary, too.</summary>
        private protected abstract bool IsSameKind(object other);

        private protected abstract bool ContentEquals(object first, object second);

        private protected static IEnumerable<TElement> GetElements<TElement>(object collection) =>
            collection as IEnumerable<TElement> ?? ((IEnumerable)collection).Cast<TElement>();

        /// <summary>Compares elements that have no order. The collections cannot look them up themselves,
        /// since they can compare them in another way. For the same reason, they can contain the same content
        /// more than once.</summary>
        private protected static bool HaveSameElements<TElement>(
            IEnumerable<TElement> first, IEnumerable<TElement> second)
        {
            // an element can be null, a tuple cannot
            var counts = new Dictionary<ValueTuple<TElement>, int>(
                ContentEqualityComparer<ValueTuple<TElement>>.Default);
            foreach (TElement element in first)
            {
                CollectionsMarshal.GetValueRefOrAddDefault(counts, new(element), out _)++;
            }
            foreach (TElement element in second)
            {
                CollectionsMarshal.GetValueRefOrAddDefault(counts, new(element), out _)--;
            }
            return counts.Values.All(count => count == 0);
        }
    }

    /// <summary>For arrays and lists, and for interfaces such as <see cref="IEnumerable{T}"/>, which are
    /// serialized as a list, too.</summary>
    private sealed class ListComparer<T, TElement> : CollectionComparer<T>
    {
        private protected override bool IsSameKind(object other) =>
            other is IList && !JavaPrimitives.IsSet(other);

        private protected override bool ContentEquals(object first, object second) =>
            GetElements<TElement>(first).SequenceEqual(
                GetElements<TElement>(second), ContentEqualityComparer<TElement>.Default);

        /// <inheritdoc/>
        /// <exception cref="InvalidProgramException">If it is a set. After it has been restored, it is a
        /// list, for which the order of the elements matters.</exception>
        public override int GetHashCode(T? value)
        {
            if (value is null)
            {
                return 0;
            }
            if (value is not IList && JavaPrimitives.IsSet(value))
            {
                throw new InvalidProgramException(
                    $"A set cannot be used in a key as '{typeof(T)}', since it would be a list after it has "
                        + $"been restored. Declare it as '{typeof(IReadOnlySet<TElement>)}' instead.");
            }
            int hash = 1;
            foreach (TElement element in GetElements<TElement>(value))
            {
                hash = (31 * hash) + ContentEqualityComparer<TElement>.Default.GetHashCode(element);
            }
            return hash;
        }
    }

    private sealed class SetComparer<T, TElement> : CollectionComparer<T>
    {
        private protected override bool IsSameKind(object other) => JavaPrimitives.IsSet(other);

        private protected override bool ContentEquals(object first, object second) =>
            HaveSameElements(GetElements<TElement>(first), GetElements<TElement>(second));

        public override int GetHashCode(T? value)
        {
            int hash = 0;
            foreach (TElement element in value is null ? [] : GetElements<TElement>(value))
            {
                hash += ContentEqualityComparer<TElement>.Default.GetHashCode(element);
            }
            return hash;
        }
    }

    private sealed class DictionaryComparer<T, TKey, TValue> : CollectionComparer<T>
    {
        private protected override bool IsSameKind(object other) => other is IDictionary;

        private protected override bool ContentEquals(object first, object second) =>
            HaveSameElements(GetEntries(first), GetEntries(second));

        public override int GetHashCode(T? value)
        {
            int hash = 0;
            foreach ((TKey key, TValue entryValue) in value is null ? [] : GetEntries(value))
            {
                hash += ContentEqualityComparer<TKey>.Default.GetHashCode(key)
                    ^ ContentEqualityComparer<TValue>.Default.GetHashCode(entryValue);
            }
            return hash;
        }

        private static IEnumerable<(TKey, TValue)> GetEntries(object dictionary)
        {
            if (dictionary is IEnumerable<KeyValuePair<TKey, TValue>> entries)
            {
                foreach ((TKey key, TValue value) in entries)
                {
                    yield return (key, value);
                }
                yield break;
            }
            foreach (DictionaryEntry entry in (IDictionary)dictionary)
            {
                yield return ((TKey)entry.Key, (TValue)entry.Value!);
            }
        }
    }

    /// <summary>For the types with their own serializer.</summary>
    /// <typeparam name="T">The type of the values.</typeparam>
    /// <typeparam name="TSerialized">The type of the serializer: <typeparamref name="T"/> or a base
    /// class.</typeparam>
    private sealed class SerializedContentComparer<T, TSerialized> : ContentEqualityComparer<T>
        where T : TSerialized
    {
        private readonly TypeSerializer<TSerialized> _serializer =
            TypeInformation.Of<TSerialized>().CreateSerializer(new SerializerConfigImpl());

        public override bool Equals(T? x, T? y) => x is null || y is null
            ? x is null && y is null
            : Serialize(x).AsSpan().SequenceEqual(Serialize(y));

        // the serializer decides whether it matters to which subclass an object belongs
        private protected override bool ObjectEquals(object first, object second) =>
            second is TSerialized other && Serialize((T)first).AsSpan().SequenceEqual(Serialize(other));

        public override int GetHashCode(T? value) => value is null ? 0 : HashBytes(Serialize(value));

        private byte[] Serialize(TSerialized value)
        {
            var output = new DataOutputSerializer(64);
            // a serializer is not thread-safe
            _serializer.Duplicate().Serialize(value, output);
            return output.GetCopyOfBuffer();
        }
    }

    /// <summary>For the user's own values, which serialize themselves.</summary>
    private sealed class ValueContentComparer<T> : ContentEqualityComparer<T>
        where T : class, IValue
    {
        public override bool Equals(T? x, T? y) => x is null || y is null
            ? x is null && y is null
            : x.GetType() == y.GetType() && Serialize(x).AsSpan().SequenceEqual(Serialize(y));

        public override int GetHashCode(T? value) => value is null ? 0 : HashBytes(Serialize(value));

        private static byte[] Serialize(T value)
        {
            var output = new DataOutputSerializer(64);
            value.Write(output);
            return output.GetCopyOfBuffer();
        }
    }

    private static int HashBytes(byte[] bytes)
    {
        int hash = 1;
        foreach (byte b in bytes)
        {
            hash = (31 * hash) + (sbyte)b;
        }
        return hash;
    }
}

/// <inheritdoc/>
/// <typeparam name="T">The type of the values.</typeparam>
internal abstract class ContentEqualityComparer<T> : ContentEqualityComparer, IEqualityComparer<T>
{
    private static ContentEqualityComparer<T>? s_default;

    /// <summary>The comparer for values of type <typeparamref name="T"/>.</summary>
    /// <exception cref="InvalidTypesException">If the content of the type is not known, because it has
    /// private fields.</exception>
    public static ContentEqualityComparer<T> Default =>
        s_default ??= (ContentEqualityComparer<T>)Create(typeof(T));

    public abstract bool Equals(T? x, T? y);

    /// <summary>Computes the hash code from the content of a value. For null, it is 0.</summary>
    public abstract int GetHashCode(T? value);

    private protected override bool ObjectEquals(object first, object second) =>
        second is T other && Equals((T)first, other);

    private protected override int GetObjectHashCode(object value) => GetHashCode((T)value);
}
