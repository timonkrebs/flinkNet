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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Heap;
using Xunit;

namespace FlinkNet.Tests.TestUtils.StateMigration;

/// <summary>
/// A data type used as state in state migration tests.
///
/// <para>This is implemented so that the type can also be used as keyed priority queue state.</para>
/// </summary>
public sealed class TestType(string key, int value)
    : IHeapPriorityQueueElement, IPriorityComparable<TestType>, IKeyed<string>
{
    public string Key { get; } = key;

    public int Value { get; } = value;

    public int InternalIndex { get; set; } = IHeapPriorityQueueElement.NotContained;

    public int ComparePriorityTo(TestType other) => Value.CompareTo(other.Value);

    public override bool Equals(object? obj) =>
        obj is TestType other && Key == other.Key && Value == other.Value;

    public override int GetHashCode() => HashCode.Combine(Key, Value);

    public override string ToString() => $"TestType(key='{Key}', value={Value})";

    /// <summary>A serializer that read / writes <see cref="TestType"/> in schema version 1.</summary>
    public sealed class V1TestTypeSerializer : TestTypeSerializerBase
    {
        public override void Serialize(TestType record, IDataOutputView target)
        {
            target.WriteUTF(record.Key);
            target.WriteInt(record.Value);
        }

        public override TestType Deserialize(IDataInputView source) =>
            new(source.ReadUTF(), source.ReadInt());

        public override TypeSerializerSnapshot<TestType> SnapshotConfiguration() =>
            new V1TestTypeSerializerSnapshot();
    }

    /// <summary>A serializer that read / writes <see cref="TestType"/> in schema version 2. Migration is
    /// required if the state was previously written with <see cref="V1TestTypeSerializer"/>.</summary>
    public sealed class V2TestTypeSerializer : TestTypeSerializerBase
    {
        private const string RandomPayload = "random-payload";

        public override void Serialize(TestType record, IDataOutputView target)
        {
            target.WriteUTF(record.Key);
            target.WriteUTF(RandomPayload);
            target.WriteInt(record.Value);
            target.WriteBoolean(true);
        }

        public override TestType Deserialize(IDataInputView source)
        {
            string key = source.ReadUTF();
            Assert.Equal(RandomPayload, source.ReadUTF());
            int value = source.ReadInt();
            Assert.True(source.ReadBoolean());
            return new TestType(key, value);
        }

        public override TypeSerializerSnapshot<TestType> SnapshotConfiguration() =>
            new V2TestTypeSerializerSnapshot();
    }

    /// <summary>A serializer that is meant to be compatible with any of the serializers only ofter being
    /// reconfigured as a new instance.</summary>
    public sealed class ReconfigurationRequiringTestTypeSerializer : TestTypeSerializerBase
    {
        public override void Serialize(TestType record, IDataOutputView target) => throw NewUsedException();

        public override TestType Deserialize(IDataInputView source) => throw NewUsedException();

        private static NotSupportedException NewUsedException() =>
            new("The serializer should have been reconfigured as a new instance; shouldn't be used.");

        public override TypeSerializerSnapshot<TestType> SnapshotConfiguration() =>
            new ReconfigurationRequiringTestTypeSerializerSnapshot();
    }

    /// <summary>A serializer that is meant to be incompatible with any of the serializers.</summary>
    public sealed class IncompatibleTestTypeSerializer : TestTypeSerializerBase
    {
        public override void Serialize(TestType record, IDataOutputView target) => throw NewUsedException();

        public override TestType Deserialize(IDataInputView source) => throw NewUsedException();

        private static NotSupportedException NewUsedException() =>
            new("This is an incompatible serializer; shouldn't be used.");

        public override TypeSerializerSnapshot<TestType> SnapshotConfiguration() =>
            new IncompatibleTestTypeSerializerSnapshot();
    }

    public abstract class TestTypeSerializerBase : TypeSerializer<TestType>
    {
        public override TestType Copy(TestType from) => new(from.Key, from.Value);

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            Serialize(Deserialize(source), target);

        public override TestType Deserialize(TestType reuse, IDataInputView source) => Deserialize(source);

        public override TestType Copy(TestType from, TestType reuse) => Copy(from);

        public override TestType CreateInstance() => throw new NotSupportedException();

        public override TypeSerializer<TestType> Duplicate() => this;

        public override bool IsImmutableType => false;

        public override int Length => -1;

        public override int GetHashCode() => GetType().GetHashCode();

        public override bool Equals(object? obj) => obj == this;
    }

    /// <summary>Base class of the snapshots, which don't contain anything.</summary>
    public abstract class TestTypeSerializerSnapshotBase : TypeSerializerSnapshot<TestType>
    {
        public override int CurrentVersion => 1;

        public override void WriteSnapshot(IDataOutputView output)
        {
        }

        public override void ReadSnapshot(int readVersion, IDataInputView input)
        {
        }
    }

    /// <summary>Snapshot class for <see cref="V1TestTypeSerializer"/>.</summary>
    public sealed class V1TestTypeSerializerSnapshot : TestTypeSerializerSnapshotBase
    {
        public override TypeSerializer<TestType> RestoreSerializer() => new V1TestTypeSerializer();

        public override TypeSerializerSchemaCompatibility<TestType> ResolveSchemaCompatibility(
            TypeSerializerSnapshot<TestType> oldSerializerSnapshot) =>
            oldSerializerSnapshot is V1TestTypeSerializerSnapshot
                ? TypeSerializerSchemaCompatibility<TestType>.CompatibleAsIs()
                : TypeSerializerSchemaCompatibility<TestType>.Incompatible();
    }

    /// <summary>Snapshot class for <see cref="V2TestTypeSerializer"/>.</summary>
    public sealed class V2TestTypeSerializerSnapshot : TestTypeSerializerSnapshotBase
    {
        public override TypeSerializer<TestType> RestoreSerializer() => new V2TestTypeSerializer();

        public override TypeSerializerSchemaCompatibility<TestType> ResolveSchemaCompatibility(
            TypeSerializerSnapshot<TestType> oldSerializerSnapshot) => oldSerializerSnapshot switch
        {
            V2TestTypeSerializerSnapshot => TypeSerializerSchemaCompatibility<TestType>.CompatibleAsIs(),
            // Migrate from V1 to V2 is supported
            V1TestTypeSerializerSnapshot =>
                TypeSerializerSchemaCompatibility<TestType>.CompatibleAfterMigration(),
            _ => TypeSerializerSchemaCompatibility<TestType>.Incompatible(),
        };
    }

    /// <summary>Snapshot class for <see cref="ReconfigurationRequiringTestTypeSerializer"/>.</summary>
    public sealed class ReconfigurationRequiringTestTypeSerializerSnapshot : TestTypeSerializerSnapshotBase
    {
        public override TypeSerializer<TestType> RestoreSerializer() =>
            new ReconfigurationRequiringTestTypeSerializer();

        // mimic the reconfiguration by just re-instantiating the correct serializer
        public override TypeSerializerSchemaCompatibility<TestType> ResolveSchemaCompatibility(
            TypeSerializerSnapshot<TestType> oldSerializerSnapshot) =>
            oldSerializerSnapshot is V1TestTypeSerializerSnapshot or V2TestTypeSerializerSnapshot
                ? TypeSerializerSchemaCompatibility<TestType>.CompatibleWithReconfiguredSerializer(
                    oldSerializerSnapshot.RestoreSerializer())
                : TypeSerializerSchemaCompatibility<TestType>.Incompatible();
    }

    /// <summary>Snapshot class for <see cref="IncompatibleTestTypeSerializer"/>.</summary>
    public sealed class IncompatibleTestTypeSerializerSnapshot : TestTypeSerializerSnapshotBase
    {
        public override TypeSerializer<TestType> RestoreSerializer() => new IncompatibleTestTypeSerializer();

        public override TypeSerializerSchemaCompatibility<TestType> ResolveSchemaCompatibility(
            TypeSerializerSnapshot<TestType> oldSerializerSnapshot) =>
            TypeSerializerSchemaCompatibility<TestType>.Incompatible();
    }
}
