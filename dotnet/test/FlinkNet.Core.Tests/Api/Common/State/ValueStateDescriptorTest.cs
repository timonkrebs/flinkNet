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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.State;

public class ValueStateDescriptorTest
{
    [Fact]
    public void TestValueStateDescriptor()
    {
        TypeSerializer<IntValue> serializer = StateDescriptorTest.CreateStatefulSerializer();

        var descr = new ValueStateDescriptor<IntValue>("testName", serializer);

        Assert.Equal("testName", descr.Name);
        Assert.Equal(StateDescriptor.StateType.Value, descr.Type);
        Assert.Equal(serializer, descr.GetSerializer());
    }

    [Fact]
    public void TestTypeInformation()
    {
        var descr = new ValueStateDescriptor<IList<string>>("testName", StateDescriptorTest.ListTypeInfo);

        descr.InitializeSerializerUnlessSet(new ExecutionConfig());

        Assert.IsType<ListSerializer<string>>(descr.GetSerializer());
    }

    [Fact]
    public void TestHashCodeEquals()
    {
        StateDescriptorTest.AssertEquality(
            name => new ValueStateDescriptor<string>(name),
            name => new ValueStateDescriptor<string>(name, StringSerializer.Instance));
        StateDescriptorTest.AssertEquality(
            name => new ValueStateDescriptor<string>(name, BasicTypeInfo.StringTypeInfo),
            name => new ValueStateDescriptor<string>(name, StringSerializer.Instance));
    }
}
