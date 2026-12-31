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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Converts restored state whose type has changed since the snapshot. This is the case if:
///
/// <list type="bullet">
/// <item><description>the state expires now, but did not before, or the other way round. Its values, the
/// elements of a list or the values of a map are <see cref="TtlValue{T}"/>s then.</description></item>
/// <item><description>it has another type that is serialized in the same way, for example <c>int?</c> instead
/// of <c>int</c>.</description></item>
/// </list>
///
/// <para>PORT NOTE: replaces Java's <c>TtlAwareSerializer</c> and the related classes. In Java, both kinds of
/// state have the same type at run time, so its state backends can replace the values one by one. Whether a
/// serializer fits is decided in the same way.</para>
/// </summary>
internal static class RestoredStateConverter
{
    /// <summary>Returns a function that converts the restored state. Returns null if the new serializer is
    /// not compatible with the state.</summary>
    /// <param name="newSerializerSnapshot">The snapshot of the new serializer.</param>
    /// <param name="previousSerializerSnapshot">The snapshot of the serializer that has written the
    /// state.</param>
    /// <param name="ttlTimeProvider">The current time for state that expires from now on.</param>
    /// <typeparam name="TFrom">The type of the restored state.</typeparam>
    /// <typeparam name="TTo">The new type.</typeparam>
    public static Func<TFrom, TTo>? Create<TFrom, TTo>(
        TypeSerializerSnapshot<TTo> newSerializerSnapshot,
        TypeSerializerSnapshot previousSerializerSnapshot,
        ITtlTimeProvider ttlTimeProvider) =>
        (Func<TFrom, TTo>?)Create(newSerializerSnapshot, previousSerializerSnapshot, ttlTimeProvider);

    /// <summary>Returns a <see cref="Func{T, TResult}"/> between the types of the snapshots, or
    /// null.</summary>
    private static Delegate? Create(
        TypeSerializerSnapshot newSnapshot,
        TypeSerializerSnapshot oldSnapshot,
        ITtlTimeProvider ttlTimeProvider)
    {
        Type newType = newSnapshot.DataType;
        Type oldType = oldSnapshot.DataType;
        if (newType == oldType)
        {
            return newSnapshot.ResolveSchemaCompatibilityUntyped(oldSnapshot).IsIncompatible()
                ? null
                : Invoke(nameof(CreateIdentity), [oldType]);
        }

        // the type of the value without the timestamp
        var newTtlSnapshot = newSnapshot as ITtlSerializerSnapshot;
        var oldTtlSnapshot = oldSnapshot as ITtlSerializerSnapshot;
        if (newTtlSnapshot is not null || oldTtlSnapshot is not null)
        {
            TypeSerializerSnapshot newValueSnapshot =
                newTtlSnapshot?.UntypedValueSerializerSnapshot ?? newSnapshot;
            TypeSerializerSnapshot oldValueSnapshot =
                oldTtlSnapshot?.UntypedValueSerializerSnapshot ?? oldSnapshot;
            string method = oldTtlSnapshot is null ? nameof(AddTimestamp)
                : newTtlSnapshot is null ? nameof(RemoveTimestamp)
                : nameof(KeepTimestamp);
            return Create(newValueSnapshot, oldValueSnapshot, ttlTimeProvider) is { } convert
                ? Invoke(
                    method, [oldValueSnapshot.DataType, newValueSnapshot.DataType], convert, ttlTimeProvider)
                : null;
        }

        // the types that the values are serialized as
        TypeSerializerSnapshot newSerialized = newSnapshot.WithoutConversion;
        TypeSerializerSnapshot oldSerialized = oldSnapshot.WithoutConversion;
        if (newSerialized != newSnapshot || oldSerialized != oldSnapshot)
        {
            return Create(newSerialized, oldSerialized, ttlTimeProvider) is { } convert
                ? Invoke(
                    nameof(ConvertType),
                    [oldType, oldSerialized.DataType, newSerialized.DataType, newType],
                    convert,
                    ttlTimeProvider)
                : null;
        }

        // the elements of a list, or the keys and values of a map
        if (IsOf(typeof(ListSerializerSnapshot<>)) || IsOf(typeof(MapSerializerSnapshot<,>)))
        {
            TypeSerializerSnapshot[] newNested = GetNestedSnapshots(newSnapshot);
            TypeSerializerSnapshot[] oldNested = GetNestedSnapshots(oldSnapshot);
            Delegate?[] converters = newNested
                .Zip(oldNested, (newElement, oldElement) => Create(newElement, oldElement, ttlTimeProvider))
                .ToArray();
            return Array.Exists(converters, converter => converter is null)
                ? null
                : Invoke(
                    converters.Length == 1 ? nameof(ConvertList) : nameof(ConvertMap),
                    [.. newNested.Zip(oldNested).SelectMany(
                        pair => new[] { pair.Second.DataType, pair.First.DataType })],
                    [.. converters!, ttlTimeProvider]);
        }
        return null;

        bool IsOf(Type genericType) =>
            Array.TrueForAll(
                [newSnapshot.GetType(), oldSnapshot.GetType()],
                type => type.IsGenericType && type.GetGenericTypeDefinition() == genericType);
    }

    private static TypeSerializerSnapshot[] GetNestedSnapshots(TypeSerializerSnapshot snapshot) =>
        ((ICompositeTypeSerializerSnapshot)snapshot).GetNestedSerializerSnapshots();

    private static Delegate Invoke(string method, Type[] typeArguments, params object[] arguments) =>
        (Delegate)typeof(RestoredStateConverter)
            .GetMethod(method, BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(typeArguments)
            .Invoke(null, BindingFlags.DoNotWrapExceptions, null, arguments, null)!;

    private static Func<T, T> CreateIdentity<T>() => value => value;

    private static Func<TFrom, TtlValue<TTo>> AddTimestamp<TFrom, TTo>(
        Func<TFrom, TTo> convert, ITtlTimeProvider ttlTimeProvider) =>
        value => new TtlValue<TTo>(convert(value), ttlTimeProvider.CurrentTimestamp);

    private static Func<TtlValue<TFrom>, TTo> RemoveTimestamp<TFrom, TTo>(
        Func<TFrom, TTo> convert, ITtlTimeProvider ttlTimeProvider) =>
        value => convert(value.UserValue);

    private static Func<TtlValue<TFrom>, TtlValue<TTo>> KeepTimestamp<TFrom, TTo>(
        Func<TFrom, TTo> convert, ITtlTimeProvider ttlTimeProvider) =>
        value => new TtlValue<TTo>(convert(value.UserValue), value.LastAccessTimestamp);

    private static Func<TFrom, TTo> ConvertType<TFrom, TFromSerialized, TToSerialized, TTo>(
        Func<TFromSerialized, TToSerialized> convert, ITtlTimeProvider ttlTimeProvider)
    {
        Func<TFrom, TFromSerialized> toSerialized = TypeConversion.Compile<TFrom, TFromSerialized>();
        Func<TToSerialized, TTo> fromSerialized = TypeConversion.Compile<TToSerialized, TTo>();
        return value =>
        {
            if (value is not null)
            {
                return fromSerialized(convert(toSerialized(value)));
            }
            return default(TTo) is null
                ? default!
                : throw new StateMigrationException(
                    $"The restored state contains null, which the type '{typeof(TTo)}' does not support.");
        };
    }

    private static Func<IList<TFrom>, IList<TTo>> ConvertList<TFrom, TTo>(
        Func<TFrom, TTo> convert, ITtlTimeProvider ttlTimeProvider) =>
        list => list.Select(convert).ToList();

    private static Func<IDictionary<TKeyFrom, TValueFrom>, IDictionary<TKeyTo, TValueTo>>
        ConvertMap<TKeyFrom, TKeyTo, TValueFrom, TValueTo>(
            Func<TKeyFrom, TKeyTo> convertKey,
            Func<TValueFrom, TValueTo> convertValue,
            ITtlTimeProvider ttlTimeProvider)
        where TKeyTo : notnull =>
        map => map.ToDictionary(
            entry => convertKey(entry.Key),
            entry => convertValue(entry.Value),
            JavaEqualityComparer<TKeyTo>.Default);
}
