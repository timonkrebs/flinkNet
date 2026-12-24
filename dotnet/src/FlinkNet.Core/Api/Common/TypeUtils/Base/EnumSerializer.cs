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
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// <see cref="TypeSerializer{T}"/> for enums. It writes the position of a constant in its list of
/// constants, and the snapshot contains the names in this list.
///
/// <para>PORT NOTE: Java lists the constants in the order of their declaration, which .NET does not
/// guarantee to know. The port lists them by their numbers, which is the same order for enums that number
/// their constants from the first to the last. Constants with the same number are one constant. A value
/// that is no constant, such as a combination of flags, cannot be serialized.</para>
/// </summary>
/// <typeparam name="T">The enum.</typeparam>
[Internal]
public sealed class EnumSerializer<T> : TypeSerializer<T>
    where T : struct, Enum
{
    private static readonly T[] EnumConstants = Enum.GetValues<T>().Distinct().Order().ToArray();

    /// <summary>
    /// The constants by their ordinals. These are the positions in <see cref="EnumConstants"/>, unless the
    /// serializer is reconfigured: then they are those of the previously serialized data, even if
    /// constants have been added or have got other numbers.
    /// </summary>
    private readonly T[] _values;

    private readonly Dictionary<T, int> _valueToOrdinal;

    /// <exception cref="ArgumentException">If the enum has no constants.</exception>
    public EnumSerializer()
        : this(EnumConstants)
    {
    }

    private EnumSerializer(T[] values)
    {
        if (values.Length == 0)
        {
            throw new ArgumentException("The enum '" + typeof(T) + "' has no constants.");
        }
        _values = values;
        _valueToOrdinal = new Dictionary<T, int>(values.Length);
        for (int i = 0; i < values.Length; i++)
        {
            // two previous constants can have the same number now, then either ordinal is right
            _valueToOrdinal.TryAdd(values[i], i);
        }
    }

    public override bool IsImmutableType => true;

    public override EnumSerializer<T> Duplicate() => this;

    public override T CreateInstance() => _values[0];

    public override T Copy(T from) => from;

    public override T Copy(T from, T reuse) => from;

    public override int Length => 4;

    /// <inheritdoc/>
    /// <exception cref="ArgumentException">If the value is not a constant of the enum.</exception>
    public override void Serialize(T record, IDataOutputView target) => target.WriteInt(GetOrdinal(record));

    public override T Deserialize(IDataInputView source) => _values[source.ReadInt()];

    public override T Deserialize(T reuse, IDataInputView source) => Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        target.WriteInt(source.ReadInt());

    /// <summary>The number that stands for a constant in the serialized data.</summary>
    /// <exception cref="ArgumentException">If the value is not a constant of the enum.</exception>
    internal int GetOrdinal(T value) =>
        _valueToOrdinal.TryGetValue(value, out int ordinal)
            ? ordinal
            : throw new ArgumentException(
                "The value '" + value + "' is not a constant of the enum '" + typeof(T) + "'.");

    [VisibleForTesting]
    internal IReadOnlyList<T> Values => _values;

    // --------------------------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        obj is EnumSerializer<T> other && _values.SequenceEqual(other._values);

    public override int GetHashCode() => typeof(T).GetHashCode();

    public override string ToString() =>
        "EnumSerializer{enumClass=" + typeof(T) + ", values=[" + string.Join(", ", _values) + "]}";

    // --------------------------------------------------------------------------------------------
    // Serializer configuration snapshotting & compatibility
    // --------------------------------------------------------------------------------------------

    public override TypeSerializerSnapshot<T> SnapshotConfiguration() => new EnumSerializerSnapshot(_values);

    /// <summary><see cref="TypeSerializerSnapshot{T}"/> for <see cref="EnumSerializer{T}"/>.</summary>
    public sealed class EnumSerializerSnapshot : TypeSerializerSnapshot<T>
    {
        private const int SnapshotVersion = 3;

        private T[] _values = [];

        /// <summary>This constructor is used when restoring from a checkpoint/savepoint.</summary>
        public EnumSerializerSnapshot()
        {
        }

        internal EnumSerializerSnapshot(T[] values) => _values = values;

        public override int CurrentVersion => SnapshotVersion;

        public override void WriteSnapshot(IDataOutputView output)
        {
            InstantiationUtil.WriteTypeName(output, typeof(T));
            output.WriteInt(_values.Length);
            foreach (T value in _values)
            {
                output.WriteUTF(Enum.GetName(value)!);
            }
        }

        /// <inheritdoc/>
        /// <exception cref="InvalidOperationException">If the enum no longer has one of the
        /// constants.</exception>
        public override void ReadSnapshot(int readVersion, IDataInputView input)
        {
            InstantiationUtil.CheckTypeName(input, typeof(T));

            string[] names = Enum.GetNames<T>();
            T[] constants = Enum.GetValues<T>();
            var values = new T[input.ReadInt()];
            for (int i = 0; i < values.Length; i++)
            {
                string name = input.ReadUTF();
                int index = Array.IndexOf(names, name);
                if (index < 0)
                {
                    throw new InvalidOperationException(
                        "Could not create a restore serializer for the enum '" + typeof(T)
                            + "', because it no longer has the constant '" + name + "'.");
                }
                values[i] = constants[index];
            }
            _values = values;
        }

        public override TypeSerializer<T> RestoreSerializer() => new EnumSerializer<T>(_values);

        public override TypeSerializerSchemaCompatibility<T> ResolveSchemaCompatibility(
            TypeSerializerSnapshot<T> oldSerializerSnapshot)
        {
            if (oldSerializerSnapshot is not EnumSerializerSnapshot oldSnapshot)
            {
                return TypeSerializerSchemaCompatibility<T>.Incompatible();
            }

            if (oldSnapshot._values.SequenceEqual(EnumConstants))
            {
                return TypeSerializerSchemaCompatibility<T>.CompatibleAsIs();
            }

            // the previous constants keep their ordinals
            T[] reconfiguredValues = [.. oldSnapshot._values, .. EnumConstants.Except(oldSnapshot._values)];
            return TypeSerializerSchemaCompatibility<T>.CompatibleWithReconfiguredSerializer(
                new EnumSerializer<T>(reconfiguredValues));
        }
    }
}
