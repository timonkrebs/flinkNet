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

public class MapStateDescriptorTest
{
    [Fact]
    public void TestMapStateDescriptor()
    {
        TypeSerializer<IntValue> valueSerializer = StateDescriptorTest.CreateStatefulSerializer();

        var descr = new MapStateDescriptor<string, IntValue>(
            "testName", StringSerializer.Instance, valueSerializer);

        Assert.Equal("testName", descr.Name);
        Assert.Equal(StateDescriptor.StateType.Map, descr.Type);
        Assert.IsType<MapSerializer<string, IntValue>>(descr.GetSerializer());
        Assert.Same(StringSerializer.Instance, descr.GetKeySerializer());
        Assert.Equal(valueSerializer, descr.GetValueSerializer());
    }

    [Fact]
    public void TestTypeInformation()
    {
        var descr = new MapStateDescriptor<IList<string>, IList<string>>(
            "testName", StateDescriptorTest.ListTypeInfo, StateDescriptorTest.ListTypeInfo);

        descr.InitializeSerializerUnlessSet(new ExecutionConfig());

        Assert.IsType<ListSerializer<string>>(descr.GetKeySerializer());
        Assert.IsType<ListSerializer<string>>(descr.GetValueSerializer());
    }

    [Fact]
    public void TestHashCodeEquals()
    {
        StateDescriptorTest.AssertEquality(
            name => new MapStateDescriptor<string, int>(name),
            name => new MapStateDescriptor<string, int>(
                name, StringSerializer.Instance, IntSerializer.Instance));
        StateDescriptorTest.AssertEquality(
            name => new MapStateDescriptor<string, int>(
                name, BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo),
            name => new MapStateDescriptor<string, int>(
                name, StringSerializer.Instance, IntSerializer.Instance));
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
        var descr = new MapStateDescriptor<IntValue, IntValue>(
            "foobar",
            StateDescriptorTest.CreateStatefulSerializer(),
            StateDescriptorTest.CreateStatefulSerializer());

        // check that we did not retrieve the same serializers
        Assert.NotSame(descr.GetKeySerializer(), descr.GetKeySerializer());
        Assert.NotSame(descr.GetValueSerializer(), descr.GetValueSerializer());
        Assert.NotSame(descr.GetSerializer(), descr.GetSerializer());
    }

    [Fact]
    public void TestInitializeSerializer()
    {
        var descr = new MapStateDescriptor<string, int?>("testName");
        Assert.Throws<InvalidOperationException>(descr.GetKeySerializer);
        Assert.Throws<InvalidOperationException>(descr.GetValueSerializer);

        descr.InitializeSerializerUnlessSet(new ExecutionConfig());

        Assert.Same(StringSerializer.Instance, descr.GetKeySerializer());
        Assert.Same(IntSerializer.Instance, descr.GetValueSerializer().WithoutConversion);
    }

    [Fact]
    public void TestUnexpectedSerializer()
    {
        var descr = new MapStateDescriptor<string, int>("testName");
        descr.InitializeSerializerUnlessSet(new NullableSerializerFactory());

        var e = Assert.Throws<InvalidOperationException>(descr.GetKeySerializer);
        Assert.Equal("Unexpected serializer type.", e.Message);
        Assert.Throws<InvalidOperationException>(descr.GetValueSerializer);
    }
}
