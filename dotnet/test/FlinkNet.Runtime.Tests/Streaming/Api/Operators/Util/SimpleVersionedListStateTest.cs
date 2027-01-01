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
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Io;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Streaming.Api.Operators.Util;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators.Util;

/// <summary>Tests for the <see cref="SimpleVersionedListState{T}"/>. Java only tests it together with the
/// operators that use it.</summary>
public sealed class SimpleVersionedListStateTest : IDisposable
{
    private readonly CloseableRegistry _closeableRegistry = new();

    private readonly IOperatorStateBackend _stateBackend;

    private readonly IListState<byte[]> _rawState;

    public SimpleVersionedListStateTest()
    {
        _stateBackend = new HashMapStateBackend().CreateOperatorStateBackend(
            new OperatorStateBackendParameters(new ExecutionConfig(), "operator", [], _closeableRegistry));
        _rawState = _stateBackend.GetListState(
            new ListStateDescriptor<byte[]>("values", PrimitiveArraySerializer<byte>.Instance));
    }

    public void Dispose()
    {
        _stateBackend.Dispose();
        _closeableRegistry.Dispose();
    }

    [Fact]
    public void TestAllOperations()
    {
        var state = new SimpleVersionedListState<int>(_rawState, new IntSerializer(1));
        Assert.Empty(state.Get()!);
        state.Add(1);
        state.AddAll([2, 3]);
        Assert.Equal([1, 2, 3], state.Get());

        state.Update([4]);
        state.Add(5);
        Assert.Equal([4, 5], state.Get());

        state.Clear();
        Assert.Empty(state.Get()!);
    }

    /// <summary>Values of an old version stay as they are until someone reads them.</summary>
    [Fact]
    public void TestVersions()
    {
        new SimpleVersionedListState<int>(_rawState, new IntSerializer(1)).Add(10);
        var state = new SimpleVersionedListState<int>(_rawState, new IntSerializer(2));
        state.Add(20);

        Assert.Equal([10, 20], state.Get());
        Assert.Equal([1, 2], _rawState.Get()!.Select(value => value[3]));
        // Every read creates new objects.
        Assert.Equal([10, 20], state.Get());
    }

    [Fact]
    public void TestValueCannotBeRead()
    {
        new SimpleVersionedListState<int>(_rawState, new IntSerializer(2)).Add(1);
        IEnumerable<int> values = new SimpleVersionedListState<int>(_rawState, new IntSerializer(1)).Get()!;

        Assert.IsType<IOException>(
            Assert.Throws<FlinkRuntimeException>(() => values.ToList()).InnerException);
    }

    /// <summary>Writes numbers. Version 2 stores them with the opposite sign.</summary>
    private sealed class IntSerializer(int version) : ISimpleVersionedSerializer<int>
    {
        public int Version => version;

        public byte[] Serialize(int value) => BitConverter.GetBytes(version == 1 ? value : -value);

        public int Deserialize(int storedVersion, byte[] serialized)
        {
            if (storedVersion > version)
            {
                throw new IOException($"Unknown version {storedVersion}");
            }
            int value = BitConverter.ToInt32(serialized);
            return storedVersion == 1 ? value : -value;
        }
    }
}
