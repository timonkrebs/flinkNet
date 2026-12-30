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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Configuration;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Runtime.State.Storage;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>
/// Tests of compressed snapshots.
///
/// <para>PORT NOTE: the port does not support them yet, so these tests check that there is a clear error. The
/// snapshots are not compressed by default.</para>
/// </summary>
public class StateSnapshotCompressionTest : AbstractStateBackendTest
{
    protected override IStateBackend GetStateBackend() => new HashMapStateBackend();

    protected override ICheckpointStorage GetCheckpointStorage() => new JobManagerCheckpointStorage();

    [Fact]
    public void TestCompressionConfiguration()
    {
        ExecutionConfig = new ExecutionConfig();
        ExecutionConfig.SetUseSnapshotCompression(true);
        Assert.Contains(
            ExecutionOptions.SnapshotCompression.Key,
            Assert.Throws<NotSupportedException>(
                () => CreateKeyedBackend(StringSerializer.Instance)).Message);
        Assert.Contains(
            ExecutionOptions.SnapshotCompression.Key,
            Assert.Throws<NotSupportedException>(() => CreateOperatorStateBackend()).Message);

        ExecutionConfig = new ExecutionConfig();
        ExecutionConfig.SetUseSnapshotCompression(false);
        CreateKeyedBackend(StringSerializer.Instance).Dispose();
        CreateOperatorStateBackend().Dispose();
    }

    [Fact]
    public void SnapshotRestoreRoundtripUncompressed()
    {
        var stateDescriptor = new ValueStateDescriptor<string>("test", StringSerializer.Instance);
        var expected =
            new Dictionary<string, string> { ["A"] = "42", ["B"] = "43", ["C"] = "44", ["D"] = "45" };
        IKeyedStateHandle? snapshot;
        using (ICheckpointableKeyedStateBackend<string> backend = CreateKeyedBackend(
            StringSerializer.Instance))
        {
            IValueState<string> state = GetState(backend, stateDescriptor);
            foreach ((string key, string value) in expected)
            {
                backend.SetCurrentKey(key);
                state.Update(value);
            }

            snapshot = RunSnapshot(backend);
        }

        using ICheckpointableKeyedStateBackend<string> restored =
            CreateKeyedBackend(StringSerializer.Instance, snapshot);
        IValueState<string> restoredState = GetState(restored, stateDescriptor);
        foreach ((string key, string value) in expected)
        {
            restored.SetCurrentKey(key);
            Assert.Equal(value, restoredState.Value());
        }
    }

    [Fact]
    public void TestRestoreCompressedState()
    {
        var output = new DataOutputSerializer(64);
        new KeyedBackendSerializationProxy(
            StringSerializer.Instance.SnapshotConfiguration(), [], compression: true)
            .Write(output);
        var keyedState = new KeyGroupsStateHandle(
            new KeyGroupRangeOffsets(new KeyGroupRange(0, 9), new long[10]),
            new ByteStreamStateHandle("keyed", output.GetCopyOfBuffer()));
        AssertCompressed(() => CreateKeyedBackend(StringSerializer.Instance, keyedState));

        output = new DataOutputSerializer(64);
        new OperatorBackendSerializationProxy([], [], compression: true).Write(output);
        var operatorState = new OperatorStreamStateHandle(
            new Dictionary<string, OperatorStateMetaInfo>
            {
                ["list"] = new([0], OperatorStateMode.SplitDistribute),
            },
            new ByteStreamStateHandle("operator", output.GetCopyOfBuffer()));
        AssertCompressed(() => CreateOperatorStateBackend(operatorState));

        static void AssertCompressed(Action restore)
        {
            Exception exception = Assert.ThrowsAny<Exception>(restore);
            Assert.Contains(
                "compressed", Assert.IsType<NotSupportedException>(exception.GetBaseException()).Message);
        }
    }
}
