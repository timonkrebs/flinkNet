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

public class ListStateDescriptorTest
{
    [Fact]
    public void TestListStateDescriptor()
    {
        TypeSerializer<IntValue> serializer = StateDescriptorTest.CreateStatefulSerializer();

        var descr = new ListStateDescriptor<IntValue>("testName", serializer);

        Assert.Equal("testName", descr.Name);
        Assert.Equal(StateDescriptor.StateType.List, descr.Type);
        Assert.IsType<ListSerializer<IntValue>>(descr.GetSerializer());
        Assert.Equal(serializer, descr.GetElementSerializer());
    }

    [Fact]
    public void TestTypeInformation()
    {
        var descr = new ListStateDescriptor<IList<string>>("testName", StateDescriptorTest.ListTypeInfo);

        descr.InitializeSerializerUnlessSet(new ExecutionConfig());

        Assert.IsType<ListSerializer<string>>(descr.GetElementSerializer());
    }

    [Fact]
    public void TestHashCodeEquals()
    {
        StateDescriptorTest.AssertEquality(
            name => new ListStateDescriptor<string>(name),
            name => new ListStateDescriptor<string>(name, StringSerializer.Instance));
        StateDescriptorTest.AssertEquality(
            name => new ListStateDescriptor<string>(name, BasicTypeInfo.StringTypeInfo),
            name => new ListStateDescriptor<string>(name, StringSerializer.Instance));
    }

    /// <summary>
    /// FLINK-6775.
    ///
    /// <para>Tests that the returned serializer is duplicated. This allows to share the state
    /// descriptor.</para>
    /// </summary>
    [Fact]
    public void TestSerializerDuplication()
    {
        var descr = new ListStateDescriptor<IntValue>(
            "foobar", StateDescriptorTest.CreateStatefulSerializer());

        // check that the retrieved serializers are not the same
        Assert.NotSame(descr.GetElementSerializer(), descr.GetElementSerializer());
        Assert.NotSame(descr.GetSerializer(), descr.GetSerializer());
    }

    [Fact]
    public void TestInitializeSerializer()
    {
        var descr = new ListStateDescriptor<int?>("testName");
        Assert.Throws<InvalidOperationException>(descr.GetElementSerializer);

        descr.InitializeSerializerUnlessSet(new ExecutionConfig());

        Assert.Same(IntSerializer.Instance, descr.GetElementSerializer().WithoutConversion);
    }

    [Fact]
    public void TestUnexpectedSerializer()
    {
        var descr = new ListStateDescriptor<int>("testName");
        descr.InitializeSerializerUnlessSet(new NullableSerializerFactory());

        var e = Assert.Throws<InvalidOperationException>(descr.GetElementSerializer);
        Assert.Equal("Unexpected serializer type.", e.Message);
    }
}
