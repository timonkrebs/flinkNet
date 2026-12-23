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


using System.Linq.Expressions;
using System.Reflection;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// A serializer for POJOs, delegating each field to a field serializer.
///
/// <para>The objects can be of a subclass. A header byte tells which class it is:
/// <list type="bullet">
/// <item><description>the class of the POJO itself;</description></item>
/// <item><description>a subclass that is registered in the configuration, followed by the number of its
/// registration;</description></item>
/// <item><description>another subclass, followed by its name.</description></item>
/// </list>
/// The objects of a subclass are written with the serializer of the subclass.</para>
///
/// <para>PORT NOTE: Java's erased <c>TypeSerializer&lt;Object&gt;[]</c> field array maps to
/// <see cref="PojoFieldSerializer{T}"/>s, which know the types of their fields.</para>
/// </summary>
/// <typeparam name="T">The type of the POJO.</typeparam>
[Internal]
public sealed class PojoSerializer<T> : TypeSerializer<T>
    where T : class
{
    // flags for the header byte
    private const byte IsNull = 1;
    private const byte NoSubclass = 2;
    private const byte IsSubclass = 4;
    private const byte IsTaggedSubclass = 8;

    /// <summary>PORT NOTE: Java can register more subclasses, but it does not read the tag correctly from
    /// the 129th on.</summary>
    private const int MaxRegisteredSubclasses = 256;

    private static readonly ConstructorInfo? Constructor = PojoFieldUtils.GetConstructor(typeof(T));

    // creates an object without the values of its fields; null if the constructor needs them, or if
    // the class is abstract
    private static readonly Func<T>? CreatePojo =
        Constructor?.GetParameters().Length == 0
            ? Expression.Lambda<Func<T>>(Expression.New(Constructor)).Compile()
            : null;

    // whether the serializers of the registered subclasses are being created
    [ThreadStatic]
    private static bool t_isCreatingRegisteredSubclasses;

    private readonly PojoFieldSerializer<T>[] _fields;

    // null if the fields of an object can be set after its creation
    private readonly PojoRecordFactory<T>? _recordFactory;

    // the position of a registered subclass is its tag
    private readonly PojoSubclassSerializer<T>[] _registeredSubclasses;

    private readonly Dictionary<Type, int> _registeredSubclassTags;

    // the other subclasses, created on the fly
    private readonly Dictionary<Type, PojoSubclassSerializer<T>> _subclasses;

    private readonly Dictionary<string, PojoSubclassSerializer<T>> _subclassesByName = [];

    private readonly ISerializerConfig _config;

    /// <summary>Creates a serializer.</summary>
    /// <param name="fieldSerializers">The serializers of the fields.</param>
    /// <param name="fields">The fields.</param>
    /// <param name="config">The configuration with the registered subclasses.</param>
    public PojoSerializer(TypeSerializer[] fieldSerializers, FieldInfo[] fields, ISerializerConfig config)
        : this(CreateFields(fieldSerializers, fields), CreateRegisteredSubclasses(config), [], config)
    {
    }

    /// <summary>Constructor to create a restore serializer or a reconfigured serializer from a
    /// <see cref="PojoSerializerSnapshot{T}"/>.</summary>
    internal PojoSerializer(
        PojoFieldSerializer<T>[] fields,
        PojoSubclassSerializer<T>[] registeredSubclasses,
        IEnumerable<PojoSubclassSerializer<T>> subclasses,
        ISerializerConfig config)
    {
        if (registeredSubclasses.Length > MaxRegisteredSubclasses)
        {
            throw new ArgumentException(
                $"{registeredSubclasses.Length} subclasses of {typeof(T)} are registered, but at most"
                    + $" {MaxRegisteredSubclasses} are possible.");
        }
        _fields = fields;
        _registeredSubclasses = registeredSubclasses;
        _registeredSubclassTags = Enumerable.Range(0, registeredSubclasses.Length)
            .ToDictionary(tag => registeredSubclasses[tag].Subclass);
        _subclasses = subclasses.ToDictionary(subclass => subclass.Subclass);
        _config = config;
        if (Constructor is not null
            && (CreatePojo is null || Array.Exists(fields, field => field.Field?.IsInitOnly == true)))
        {
            _recordFactory = new PojoRecordFactory<T>(Constructor, fields);
        }
    }

    /// <summary>Constructor to duplicate a serializer.</summary>
    private PojoSerializer(PojoSerializer<T> other)
    {
        _fields = Array.ConvertAll(other._fields, field => field.Duplicate());
        _recordFactory = other._recordFactory;
        _registeredSubclasses =
            Array.ConvertAll(other._registeredSubclasses, subclass => subclass.Duplicate());
        _registeredSubclassTags = other._registeredSubclassTags;
        _subclasses = other._subclasses.ToDictionary(entry => entry.Key, entry => entry.Value.Duplicate());
        _config = other._config;
    }

    private static PojoFieldSerializer<T>[] CreateFields(
        TypeSerializer[] fieldSerializers, FieldInfo[] fields)
    {
        if (fieldSerializers.Length != fields.Length)
        {
            throw new ArgumentException(
                $"The number of fields ({fields.Length}) does not match the number of field serializers"
                    + $" ({fieldSerializers.Length}).");
        }
        return fieldSerializers
            .Zip(fields, (serializer, field) => serializer.CreatePojoField<T>(field))
            .ToArray();
    }

    /// <summary>
    /// Creates the serializers of the registered subclasses.
    ///
    /// <para>PORT NOTE: a subclass can have a field of the type of this POJO, for which Java uses Kryo. In
    /// the port, the field has a POJO serializer. This one does not know the registered subclasses, because
    /// it would contain itself, so it writes their names.</para>
    /// </summary>
    private static PojoSubclassSerializer<T>[] CreateRegisteredSubclasses(ISerializerConfig config)
    {
        if (t_isCreatingRegisteredSubclasses)
        {
            return [];
        }
        t_isCreatingRegisteredSubclasses = true;
        try
        {
            return config.RegisteredPojoTypes
                // we only want those classes that are not our own class and are actually sub-classes
                .Where(type => type != typeof(T) && typeof(T).IsAssignableFrom(type))
                .Select(subclass => CreateSubclassSerializer(subclass, config))
                .ToArray();
        }
        finally
        {
            t_isCreatingRegisteredSubclasses = false;
        }
    }

    /// <summary>Creates a new serializer for the objects of a subclass.</summary>
    internal static PojoSubclassSerializer<T> CreateSubclassSerializer(
        Type subclass, ISerializerConfig config) =>
        TypeExtractor.CreateTypeInfo(subclass).CreateSerializer(config).CreatePojoSubclass<T>();

    // --------------------------------------------------------------------------------------------

    internal IReadOnlyList<PojoFieldSerializer<T>> Fields => _fields;

    internal IReadOnlyList<PojoSubclassSerializer<T>> RegisteredSubclasses => _registeredSubclasses;

    /// <summary>The subclasses that are not registered, but of which there were objects.</summary>
    internal IReadOnlyCollection<PojoSubclassSerializer<T>> NonRegisteredSubclasses => _subclasses.Values;

    public override bool IsImmutableType => false;

    // always a new object, since a serializer changes when it finds a new subclass
    public override PojoSerializer<T> Duplicate() => new(this);

    /// <inheritdoc/>
    /// <remarks>Returns null if the class is abstract, or if its constructor needs the values of the
    /// fields.</remarks>
    public override T CreateInstance()
    {
        if (CreatePojo is null)
        {
            return null!;
        }
        T pojo = CreatePojo();
        foreach (PojoFieldSerializer<T> field in _fields)
        {
            field.CreateInstance(pojo);
        }
        return pojo;
    }

    private static T Instantiate() =>
        CreatePojo is null
            ? throw new InvalidOperationException($"Cannot instantiate {typeof(T)}.")
            : CreatePojo();

    /// <inheritdoc/>
    /// <remarks>Null stays null, also in the fields.</remarks>
    public override T Copy(T from)
    {
        if (from is null)
        {
            return from!;
        }

        Type actualType = from.GetType();
        if (actualType != typeof(T))
        {
            return GetSubclassSerializer(actualType).Copy(from);
        }
        if (_recordFactory is not null)
        {
            return _recordFactory.Copy(_fields, from, null);
        }
        T target = Instantiate();
        foreach (PojoFieldSerializer<T> field in _fields)
        {
            field.Copy(from, target, reuse: false);
        }
        return target;
    }

    /// <inheritdoc/>
    /// <remarks>Null stays null, also in the fields.</remarks>
    public override T Copy(T from, T reuse)
    {
        if (from is null)
        {
            return from!;
        }

        Type actualType = from.GetType();
        if (reuse?.GetType() != actualType)
        {
            // cannot reuse, do a non-reuse copy
            return Copy(from);
        }
        if (actualType != typeof(T))
        {
            return GetSubclassSerializer(actualType).Copy(from, reuse);
        }
        if (_recordFactory is not null)
        {
            return _recordFactory.Copy(_fields, from, reuse);
        }
        foreach (PojoFieldSerializer<T> field in _fields)
        {
            field.Copy(from, reuse, reuse: true);
        }
        return reuse;
    }

    public override int Length => -1;

    /// <inheritdoc/>
    /// <remarks>The object, and each of its fields, can be null.</remarks>
    public override void Serialize(T record, IDataOutputView target)
    {
        if (record is null)
        {
            target.WriteByte(IsNull);
            return;
        }

        Type actualType = record.GetType();
        if (actualType == typeof(T))
        {
            target.WriteByte(NoSubclass);
            foreach (PojoFieldSerializer<T> field in _fields)
            {
                field.Serialize(record, target);
            }
        }
        else if (_registeredSubclassTags.TryGetValue(actualType, out int tag))
        {
            target.WriteByte(IsTaggedSubclass);
            target.WriteByte(tag);
            _registeredSubclasses[tag].Serialize(record, target);
        }
        else
        {
            PojoSubclassSerializer<T> subclass = GetSubclassSerializer(actualType);
            target.WriteByte(IsSubclass);
            target.WriteUTF(subclass.SubclassName);
            subclass.Serialize(record, target);
        }
    }

    public override T Deserialize(IDataInputView source) => Deserialize(null!, source);

    /// <inheritdoc/>
    /// <remarks>The object is only reused if it is of the serialized class, and if its fields can be
    /// changed. Otherwise, the values of its fields are reused if possible.
    ///
    /// <para>PORT NOTE: Java never reuses records either, but it changes the <c>final</c> fields of
    /// other objects.</para></remarks>
    public override T Deserialize(T reuse, IDataInputView source)
    {
        byte flags = source.ReadByte();
        if ((flags & IsNull) != 0)
        {
            return null!;
        }
        if ((flags & IsSubclass) != 0)
        {
            return GetSubclassSerializer(source.ReadUTF()).Deserialize(reuse, source);
        }
        if ((flags & IsTaggedSubclass) != 0)
        {
            return GetRegisteredSubclass(source.ReadByte()).Deserialize(reuse, source);
        }
        CheckFlags(flags);

        bool canReuse = reuse?.GetType() == typeof(T);
        if (_recordFactory is not null)
        {
            return _recordFactory.Deserialize(_fields, source, canReuse ? reuse : null);
        }
        T pojo = canReuse ? reuse! : Instantiate();
        foreach (PojoFieldSerializer<T> field in _fields)
        {
            field.Deserialize(pojo, source, canReuse);
        }
        return pojo;
    }

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        byte flags = source.ReadByte();
        target.WriteByte(flags);
        if ((flags & IsNull) != 0)
        {
            return;
        }
        if ((flags & IsSubclass) != 0)
        {
            string name = source.ReadUTF();
            target.WriteUTF(name);
            GetSubclassSerializer(name).Copy(source, target);
            return;
        }
        if ((flags & IsTaggedSubclass) != 0)
        {
            byte tag = source.ReadByte();
            target.WriteByte(tag);
            GetRegisteredSubclass(tag).Copy(source, target);
            return;
        }
        CheckFlags(flags);
        foreach (PojoFieldSerializer<T> field in _fields)
        {
            field.Copy(source, target);
        }
    }

    private static void CheckFlags(byte flags)
    {
        if ((flags & NoSubclass) == 0)
        {
            throw new IOException($"Unknown POJO flags {flags}, this should not happen.");
        }
    }

    // --------------------------------------------------------------------------------------------
    //  Subclasses
    // --------------------------------------------------------------------------------------------

    private PojoSubclassSerializer<T> GetRegisteredSubclass(byte tag) =>
        tag < _registeredSubclasses.Length
            ? _registeredSubclasses[tag]
            : throw new IOException(
                $"The serialized POJO is of the registered subclass {tag} of {typeof(T)}, but only"
                    + $" {_registeredSubclasses.Length} subclasses are registered.");

    /// <summary>Returns the serializer of a subclass, and creates it if it does not exist yet.</summary>
    internal PojoSubclassSerializer<T> GetSubclassSerializer(Type subclass)
    {
        // PORT NOTE: Java creates another serializer to copy the objects of a registered subclass
        if (_registeredSubclassTags.TryGetValue(subclass, out int tag))
        {
            return _registeredSubclasses[tag];
        }
        return GetNonRegisteredSubclass(subclass);
    }

    private PojoSubclassSerializer<T> GetNonRegisteredSubclass(Type subclass)
    {
        if (!_subclasses.TryGetValue(subclass, out PojoSubclassSerializer<T>? serializer))
        {
            serializer = CreateSubclassSerializer(subclass, _config);
            _subclasses.Add(subclass, serializer);
        }
        return serializer;
    }

    private PojoSubclassSerializer<T> GetSubclassSerializer(string name)
    {
        if (!_subclassesByName.TryGetValue(name, out PojoSubclassSerializer<T>? serializer))
        {
            Type subclass = InstantiationUtil.ResolveTypeByName(name);
            if (!typeof(T).IsAssignableFrom(subclass))
            {
                throw new IOException(
                    $"The serialized POJO is of {subclass}, which is not a subclass of {typeof(T)}.");
            }
            serializer = GetNonRegisteredSubclass(subclass);
            _subclassesByName.Add(name, serializer);
        }
        return serializer;
    }

    // --------------------------------------------------------------------------------------------

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: Java compares the serializers of the fields, but not the fields. A serializer that
    /// has them in another order can thus be equal, although it writes other data.</remarks>
    public override bool Equals(object? obj) =>
        ReferenceEquals(obj, this)
            || (obj is PojoSerializer<T> other
                && _fields.Select(field => (field.Name, field.Serializer))
                    .SequenceEqual(other._fields.Select(field => (field.Name, field.Serializer)))
                && _registeredSubclasses.Select(subclass => (subclass.Subclass, subclass.Serializer))
                    .SequenceEqual(
                        other._registeredSubclasses.Select(
                            subclass => (subclass.Subclass, subclass.Serializer))));

    public override int GetHashCode()
    {
        var hash = default(HashCode);
        hash.Add(typeof(T));
        foreach (PojoFieldSerializer<T> field in _fields)
        {
            hash.Add(field.Serializer);
        }
        foreach (PojoSubclassSerializer<T> subclass in _registeredSubclasses)
        {
            hash.Add(subclass.Serializer);
        }
        return hash.ToHashCode();
    }

    public override PojoSerializerSnapshot<T> SnapshotConfiguration() => new(this, _config);
}
