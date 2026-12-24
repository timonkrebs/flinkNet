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

using FlinkNet.Api.Common.State.V2;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils.Base;
using Xunit;

namespace FlinkNet.Tests.Api.Common.State.V2;

public class ValueStateDescriptorTest
{
    [Fact]
    public void TestValueStateDescriptor()
    {
        var descr = new ValueStateDescriptor<int>("testName", IntSerializer.Instance);

        Assert.Equal("testName", descr.StateId);
        Assert.Equal(StateDescriptor.StateType.Value, descr.Type);
        Assert.Same(IntSerializer.Instance, descr.GetSerializer());
    }

    [Fact]
    public void TestTypeInformation()
    {
        var descr = new ValueStateDescriptor<IList<string>>(
            "testName", State.StateDescriptorTest.ListTypeInfo);

        Assert.Same(State.StateDescriptorTest.ListTypeInfo, descr.TypeInformation);
    }

    [Fact]
    public void TestHashCodeAndEquals()
    {
        StateDescriptorTest.AssertEquality(
            stateId => new ValueStateDescriptor<string>(stateId),
            stateId => new ValueStateDescriptor<string>(stateId, StringSerializer.Instance));
        StateDescriptorTest.AssertEquality(
            stateId => new ValueStateDescriptor<string>(stateId, BasicTypeInfo.StringTypeInfo),
            stateId => new ValueStateDescriptor<string>(stateId, StringSerializer.Instance));
    }
}
