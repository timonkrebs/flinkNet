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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Tests.TestUtils.StateMigration;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for the state backends as created by the <see cref="HashMapStateBackend"/>, with
/// checkpoints in memory.</summary>
public class HashMapStateBackendMigrationTest : StateBackendMigrationTestBase
{
    protected override IStateBackend GetStateBackend() => new HashMapStateBackend();

    protected override ICheckpointStorage GetCheckpointStorage() => new JobManagerCheckpointStorage();

    /// <summary>Not in Java: restored state is copied with the new serializer, since the old one might not
    /// know all of it.</summary>
    [Fact]
    public void TestCopyWithNewSerializer()
    {
        IKeyedStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            backend.SetCurrentKey(1);
            GetState(backend, new ValueStateDescriptor<TestType>("test", new TestType.V1TestTypeSerializer()))
                .Update(new TestType("a", 1));
            snapshot = RunSnapshot(backend)!;
        }

        var newSerializer = new CopyCountingSerializer();
        using ICheckpointableKeyedStateBackend<int> restored = CreateKeyedBackend(
            IntSerializer.Instance, snapshot);
        IValueState<TestType> state = GetState(
            restored, new ValueStateDescriptor<TestType>("test", newSerializer));
        restored.SetCurrentKey(1);
        TestType? value = state.Value();
        Assert.Equal(0, newSerializer.Copies);

        // a snapshot still needs the old value
        StartSnapshot(restored, StreamFactory);
        Assert.NotSame(value, state.Value());
        Assert.Equal(value, state.Value());
        Assert.Equal(1, newSerializer.Copies);
    }

    private sealed class CopyCountingSerializer : TestType.TestTypeSerializerBase
    {
        private readonly TestType.V2TestTypeSerializer _serializer = new();

        public int Copies { get; private set; }

        public override TestType Copy(TestType from)
        {
            Copies++;
            return base.Copy(from);
        }

        public override void Serialize(TestType record, IDataOutputView target) =>
            _serializer.Serialize(record, target);

        public override TestType Deserialize(IDataInputView source) => _serializer.Deserialize(source);

        public override TypeSerializerSnapshot<TestType> SnapshotConfiguration() =>
            _serializer.SnapshotConfiguration();
    }
}

/// <summary>Like <see cref="HashMapStateBackendMigrationTest"/>, but with checkpoints in files.</summary>
public class HashMapStateBackendWithFsStorageMigrationTest : StateBackendMigrationTestBase
{
    protected override IStateBackend GetStateBackend() => new HashMapStateBackend();

    protected override ICheckpointStorage GetCheckpointStorage() =>
        new FileSystemCheckpointStorage(Temp.NewPath());
}

/// <summary>Like <see cref="HashMapStateBackendMigrationTest"/>, but takes savepoints. Not in Java.</summary>
public class HashMapStateBackendWithSavepointsMigrationTest : HashMapStateBackendMigrationTest
{
    protected override bool UseSavepoints => true;
}
