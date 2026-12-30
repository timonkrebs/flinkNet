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

using FlinkNet.Runtime.State.Metainfo;
using Xunit;
using static FlinkNet.Runtime.State.Metainfo.StateMetaInfoSnapshot;

namespace FlinkNet.Tests.Runtime.State.Metainfo;

/// <summary>
/// This test fixes the enum constants in <see cref="StateMetaInfoSnapshot"/> because any changes can break
/// backwards compatibility. Consider this before changing this test.
///
/// <para>PORT NOTE: the keys are strings in the port, since only their names are part of the format. The
/// state of the asynchronous state API (<c>KEY_VALUE_V2</c>) is missing, as is the serializer of the keys of
/// a map (<c>USER_KEY_SERIALIZER</c>), which only such state uses.</para>
/// </summary>
public class StateMetaInfoSnapshotEnumConstantsTest
{
    [Fact]
    public void TestFixedBackendStateTypeEnumConstants()
    {
        Assert.Equal(4, Enum.GetValues<BackendStateType>().Length);
        Assert.Equal(0, (int)BackendStateType.KeyValue);
        Assert.Equal(1, (int)BackendStateType.Operator);
        Assert.Equal(2, (int)BackendStateType.Broadcast);
        Assert.Equal(3, (int)BackendStateType.PriorityQueue);
    }

    [Fact]
    public void TestFixedOptionsEnumConstants()
    {
        Assert.Equal("KEYED_STATE_TYPE", CommonOptionsKeys.KeyedStateType);
        Assert.Equal("OPERATOR_STATE_DISTRIBUTION_MODE", CommonOptionsKeys.OperatorStateDistributionMode);
    }

    [Fact]
    public void TestFixedSerializerEnumConstants()
    {
        Assert.Equal("KEY_SERIALIZER", CommonSerializerKeys.KeySerializer);
        Assert.Equal("NAMESPACE_SERIALIZER", CommonSerializerKeys.NamespaceSerializer);
        Assert.Equal("VALUE_SERIALIZER", CommonSerializerKeys.ValueSerializer);
    }
}
