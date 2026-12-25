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
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;
using static FlinkNet.Api.Common.TypeUtils.CompositeTypeSerializerUtil;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Snapshot class for the <see cref="PojoSerializer{T}"/>. It has the following format:
///
/// <code>
/// +-----------------------------------------------------------------------------------+
/// |                                  POJO class name                                  |
/// +----------------------------+------------------------------------------------------+
/// |      number of fields      |   (field name, field, field serializer snapshot)     |
/// |                            |                        tuples                        |
/// +----------------------------+------------------------------------------------------+
/// |         number of          | (registered subclass name, subclass serializer       |
/// |   registered subclasses    |                    snapshot) pairs                   |
/// +----------------------------+------------------------------------------------------+
/// |         number of          | (non-registered subclass name, subclass serializer   |
/// | non-registered subclasses  |                    snapshot) pairs                   |
/// +----------------------------+------------------------------------------------------+
/// </code>
///
/// <para>PORT NOTE: Java keeps the content in a class of its own, <c>PojoSerializerSnapshotData</c>.
/// As with <see cref="TupleSerializerSnapshot{T}"/>, the POJO class name is only an integrity check
/// here.</para>
/// </summary>
/// <typeparam name="T">The type of the POJO.</typeparam>
[Internal]
public sealed class PojoSerializerSnapshot<T> : TypeSerializerSnapshot<T>
    where T : class
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(PojoSerializerSnapshot<T>));

    /// <summary>Java retains 1 for an older snapshot class.</summary>
    private const int SnapshotVersion = 2;

    // why a key or a value is absent, by the name of the key
    private readonly Dictionary<string, Exception> _readErrors = [];

    // creates the serializers of subclasses for the compatibility check; not a part of the snapshot
    private readonly ISerializerConfig _config = new SerializerConfigImpl();

    // the key of a field that the POJO no longer has is absent
    private LinkedOptionalMap<FieldInfo, TypeSerializerSnapshot> _fields = new();

    private LinkedOptionalMap<Type, TypeSerializerSnapshot> _registeredSubclasses = new();

    private LinkedOptionalMap<Type, TypeSerializerSnapshot> _nonRegisteredSubclasses = new();

    /// <summary>Constructor for reading the snapshot.</summary>
    public PojoSerializerSnapshot()
    {
    }

    /// <summary>Constructor for writing the snapshot.</summary>
    internal PojoSerializerSnapshot(PojoSerializer<T> serializer, ISerializerConfig config)
    {
        _config = config;
        foreach (PojoFieldSerializer<T> field in serializer.Fields)
        {
            // a restored serializer can have fields that the POJO no longer has
            string name = field.Name ?? $"missing-field-at-{_fields.Count}";
            _fields.Put(name, field.Field, field.Serializer.UntypedSnapshotConfiguration());
        }
        PutSubclasses(serializer.RegisteredSubclasses, _registeredSubclasses);
        PutSubclasses(serializer.NonRegisteredSubclasses, _nonRegisteredSubclasses);
    }

    private static void PutSubclasses(
        IEnumerable<PojoSubclassSerializer<T>> subclasses,
        LinkedOptionalMap<Type, TypeSerializerSnapshot> snapshots)
    {
        foreach (PojoSubclassSerializer<T> subclass in subclasses)
        {
            snapshots.Put(
                subclass.SubclassName,
                subclass.Subclass,
                subclass.Serializer.UntypedSnapshotConfiguration());
        }
    }

    public override int CurrentVersion => SnapshotVersion;

    public override void WriteSnapshot(IDataOutputView output)
    {
        InstantiationUtil.WriteTypeName(output, typeof(T));
        LinkedOptionalMapSerializer.WriteOptionalMap(
            output, _fields, PojoFieldUtils.WriteField, WriteVersionedSnapshot);
        WriteSubclasses(output, _registeredSubclasses);
        WriteSubclasses(output, _nonRegisteredSubclasses);
    }

    private static void WriteSubclasses(
        IDataOutputView output, LinkedOptionalMap<Type, TypeSerializerSnapshot> subclasses) =>
        LinkedOptionalMapSerializer.WriteOptionalMap(
            output,
            subclasses,
            // the name of the key already is that of the subclass
            keyWriter: static (_, _) => { },
            WriteVersionedSnapshot);

    public override void ReadSnapshot(int readVersion, IDataInputView input)
    {
        if (readVersion != SnapshotVersion)
        {
            throw new ArgumentException($"unrecognized read version {readVersion}");
        }
        InstantiationUtil.CheckTypeName(input, typeof(T));
        _fields = LinkedOptionalMapSerializer.ReadOptionalMap(
            input,
            keyReader: static (frame, _) => PojoFieldUtils.ReadField(frame, typeof(T)),
            ReadNestedSnapshot);
        _registeredSubclasses = ReadSubclasses(input);
        _nonRegisteredSubclasses = ReadSubclasses(input);
    }

    private LinkedOptionalMap<Type, TypeSerializerSnapshot> ReadSubclasses(IDataInputView input) =>
        LinkedOptionalMapSerializer.ReadOptionalMap(
            input,
            keyReader: (_, name) => TryRead(name, () => InstantiationUtil.ResolveTypeByName(name)),
            ReadNestedSnapshot);

    private TypeSerializerSnapshot? ReadNestedSnapshot(IDataInputView frame, string name) =>
        TryRead(name, () => ReadVersionedSnapshot(frame));

    // PORT NOTE: Java only logs the exception. The port also keeps it for the time when the item is
    // needed.
    private TItem? TryRead<TItem>(string name, Func<TItem?> read)
        where TItem : class
    {
        try
        {
            return read();
        }
        catch (Exception e)
        {
            Log.LogWarning(e, "Exception while reading {Item}", name);
            _readErrors.TryAdd(name, e);
            return null;
        }
    }

    // --------------------------------------------------------------------------------------------

    public override TypeSerializer<T> RestoreSerializer() =>
        new PojoSerializer<T>(
            _fields.Select(
                field => RestoreSerializer(field.KeyName, field.Value).CreatePojoField<T>(field.Key))
                .ToArray(),
            RestoreSubclasses(_registeredSubclasses).ToArray(),
            RestoreSubclasses(_nonRegisteredSubclasses),
            new SerializerConfigImpl());

    private IEnumerable<PojoSubclassSerializer<T>> RestoreSubclasses(
        LinkedOptionalMap<Type, TypeSerializerSnapshot> subclasses) =>
        subclasses.Select(
            subclass => RestoreSerializer(subclass.KeyName, subclass.Value).CreatePojoSubclass<T>());

    private TypeSerializer RestoreSerializer(string name, TypeSerializerSnapshot? snapshot) =>
        snapshot is null
            ? throw new InvalidOperationException(
                $"The snapshot of the serializer for {typeof(T)} contains '{name}', which could not be"
                    + " read.",
                _readErrors.GetValueOrDefault(name))
            : snapshot.RestoreSerializerUntyped();

    /// <inheritdoc/>
    /// <remarks>
    /// New and removed fields require a migration. Otherwise, the fields keep their old order, and the
    /// registered subclasses keep their tags. New subclasses are added after them.
    ///
    /// <para>PORT NOTE: Java continues to use the old serializer for the subclasses that were not
    /// registered, or are not registered any more. It never checks whether they have changed, so the
    /// values of their new fields get lost. The port compares them as those that are registered.</para>
    /// </remarks>
    /// <exception cref="InvalidTypesException">If an old subclass is no POJO any more. The message tells the
    /// reason. PORT NOTE: Java uses Kryo for it, and is incompatible then.</exception>
    public override TypeSerializerSchemaCompatibility<T> ResolveSchemaCompatibility(
        TypeSerializerSnapshot<T> oldSerializerSnapshot)
    {
        if (oldSerializerSnapshot is not PojoSerializerSnapshot<T> old
            || old._registeredSubclasses.HasAbsentKeysOrValues()
            || old._nonRegisteredSubclasses.HasAbsentKeysOrValues())
        {
            return TypeSerializerSchemaCompatibility<T>.Incompatible();
        }

        // the fields that both have; the old key is absent if the POJO no longer has the field
        Dictionary<string, TypeSerializerSnapshot?> newFields =
            _fields.ToDictionary(field => field.KeyName, field => field.Value);
        KeyValuePair<FieldInfo, TypeSerializerSnapshot>[] preexistingFields = old._fields
            .GetPresentEntries()
            .Where(field => newFields.ContainsKey(PojoFieldUtils.GetName(field.Key)))
            .ToArray();
        IntermediateCompatibilityResult<T> fieldsResult = Resolve(
            preexistingFields, field => newFields[PojoFieldUtils.GetName(field)]!);

        IReadOnlyList<KeyValuePair<Type, TypeSerializerSnapshot>> registrations =
            _registeredSubclasses.GetPresentEntries();
        var registeredSnapshots = new Dictionary<Type, TypeSerializerSnapshot>(registrations);
        TypeSerializerSnapshot GetNewSnapshot(Type subclass) =>
            registeredSnapshots.GetValueOrDefault(subclass)
                ?? PojoSerializer<T>.CreateSubclassSerializer(subclass, _config)
                    .Serializer.UntypedSnapshotConfiguration();

        IReadOnlyList<KeyValuePair<Type, TypeSerializerSnapshot>> oldRegistrations =
            old._registeredSubclasses.GetPresentEntries();
        IntermediateCompatibilityResult<T> registeredResult = Resolve(oldRegistrations, GetNewSnapshot);

        // A subclass that is registered now will be written with a tag. The old serializer is still there to
        // read the old objects, so they need no migration.
        ILookup<bool, KeyValuePair<Type, TypeSerializerSnapshot>> oldNonRegistered = old
            ._nonRegisteredSubclasses
            .GetPresentEntries()
            .ToLookup(subclass => registeredSnapshots.ContainsKey(subclass.Key));
        IntermediateCompatibilityResult<T> nowRegisteredResult =
            Resolve(oldNonRegistered[true], GetNewSnapshot);
        IntermediateCompatibilityResult<T> nonRegisteredResult =
            Resolve(oldNonRegistered[false], GetNewSnapshot);

        if (fieldsResult.IsIncompatible()
            || registeredResult.IsIncompatible()
            || nowRegisteredResult.IsIncompatible()
            || nonRegisteredResult.IsIncompatible())
        {
            return TypeSerializerSchemaCompatibility<T>.Incompatible();
        }

        bool hasRemovedFields = preexistingFields.Length < old._fields.Count;
        bool hasNewFields = preexistingFields.Length < _fields.Count;
        if (hasRemovedFields
            || hasNewFields
            || fieldsResult.IsCompatibleAfterMigration()
            || registeredResult.IsCompatibleAfterMigration()
            || nonRegisteredResult.IsCompatibleAfterMigration())
        {
            return TypeSerializerSchemaCompatibility<T>.CompatibleAfterMigration();
        }

        // PORT NOTE: Java does not compare the order of the fields. PojoTypeInfo sorts them, but a serializer
        // can also be created with another order, and would then read the values into the wrong fields.
        IEnumerable<string> oldOrder = preexistingFields.Select(field => PojoFieldUtils.GetName(field.Key));
        IEnumerable<Type> oldTags = oldRegistrations.Select(subclass => subclass.Key);
        if (oldOrder.SequenceEqual(_fields.Select(field => field.KeyName))
            && oldTags.SequenceEqual(
                registrations.Take(oldRegistrations.Count).Select(subclass => subclass.Key))
            && old._nonRegisteredSubclasses.Count == 0
            && fieldsResult.IsCompatibleAsIs()
            && registeredResult.IsCompatibleAsIs())
        {
            return TypeSerializerSchemaCompatibility<T>.CompatibleAsIs();
        }

        IEnumerable<PojoFieldSerializer<T>> fields = preexistingFields.Zip(
            fieldsResult.GetNestedSerializers(),
            (field, serializer) => serializer.CreatePojoField<T>(field.Key));
        IEnumerable<TypeSerializer> registered = registeredResult.GetNestedSerializers()
            .Concat(Restore(registrations.ExceptBy(oldTags, subclass => subclass.Key)));
        IEnumerable<TypeSerializer> nonRegistered = nonRegisteredResult.GetNestedSerializers()
            .Concat(Restore(oldNonRegistered[true]));
        return TypeSerializerSchemaCompatibility<T>.CompatibleWithReconfiguredSerializer(
            new PojoSerializer<T>(
                fields.ToArray(),
                registered.Select(serializer => serializer.CreatePojoSubclass<T>()).ToArray(),
                nonRegistered.Select(serializer => serializer.CreatePojoSubclass<T>()),
                _config));

        static IEnumerable<TypeSerializer> Restore(
            IEnumerable<KeyValuePair<Type, TypeSerializerSnapshot>> subclasses) =>
            subclasses.Select(subclass => subclass.Value.RestoreSerializerUntyped());
    }

    private static IntermediateCompatibilityResult<T> Resolve<TKey>(
        IEnumerable<KeyValuePair<TKey, TypeSerializerSnapshot>> oldSnapshots,
        Func<TKey, TypeSerializerSnapshot> getNewSnapshot) =>
        ConstructIntermediateCompatibilityResult<T>(
            oldSnapshots.Select(snapshot => getNewSnapshot(snapshot.Key)).ToArray(),
            oldSnapshots.Select(snapshot => snapshot.Value).ToArray());
}
