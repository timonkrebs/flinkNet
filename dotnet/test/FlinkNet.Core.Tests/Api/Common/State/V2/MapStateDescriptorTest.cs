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
using FlinkNet.Api.Common.State.V2;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.State.V2;

public class MapStateDescriptorTest
{
    [Fact]
    public void TestMapStateDescriptor()
    {
        var descr = new MapStateDescriptor<string, int>(
            "testName", StringSerializer.Instance, IntSerializer.Instance);

        Assert.Equal("testName", descr.StateId);
        Assert.Equal(StateDescriptor.StateType.Map, descr.Type);
        Assert.True(descr.IsSerializerInitialized);
        Assert.Same(StringSerializer.Instance, descr.GetUserKeySerializer());
        Assert.Same(IntSerializer.Instance, descr.GetSerializer());
        Assert.Null(descr.UserKeyTypeInformation);
        Assert.Null(descr.TypeInformation);
    }

    [Fact]
    public void TestInitializeSerializers()
    {
        var descr = new MapStateDescriptor<string, int?>("testName");
        AssertNotInitialized(descr);
        descr.InitializeSerializerUnlessSet(new ExecutionConfig());

        Assert.True(descr.IsSerializerInitialized);
        Assert.Same(StringSerializer.Instance, descr.GetUserKeySerializer());
        Assert.Same(IntSerializer.Instance, descr.GetSerializer().WithoutConversion);
        Assert.Same(BasicTypeInfo.StringTypeInfo, descr.UserKeyTypeInformation);
        Assert.Same(BasicTypeInfo.IntTypeInfo, descr.TypeInformation!.WithoutConversion);
    }

    [Fact]
    public void TestInitializeSerializersWithFactory()
    {
        var descr = new MapStateDescriptor<string, long>(
            "testName", BasicTypeInfo.StringTypeInfo, BasicTypeInfo.LongTypeInfo);
        AssertNotInitialized(descr);
        var factory = new NullableSerializerFactory();
        descr.InitializeSerializerUnlessSet(factory);

        Assert.True(descr.IsSerializerInitialized);
        Assert.Equal(
            factory.CreateSerializer(BasicTypeInfo.StringTypeInfo), descr.GetUserKeySerializer());
        Assert.Equal(factory.CreateSerializer(BasicTypeInfo.LongTypeInfo), descr.GetSerializer());
    }

    private static void AssertNotInitialized<TKey, TValue>(MapStateDescriptor<TKey, TValue> descr)
        where TKey : notnull
    {
        Assert.False(descr.IsSerializerInitialized);
        Assert.Throws<InvalidOperationException>(descr.GetUserKeySerializer);
        Assert.Throws<InvalidOperationException>(descr.GetSerializer);
    }

    [Fact]
    public void TestTypeInformation()
    {
        var descr = new MapStateDescriptor<IList<string>, IList<string>>(
            "testName", State.StateDescriptorTest.ListTypeInfo, State.StateDescriptorTest.ListTypeInfo);

        Assert.Same(State.StateDescriptorTest.ListTypeInfo, descr.UserKeyTypeInformation);
        Assert.Same(State.StateDescriptorTest.ListTypeInfo, descr.TypeInformation);
    }

    [Fact]
    public void TestSerializerDuplication()
    {
        TypeSerializer<IntValue> serializer = State.StateDescriptorTest.CreateStatefulSerializer();
        var descr = new MapStateDescriptor<IntValue, IntValue>("foobar", serializer, serializer);

        Assert.NotSame(descr.GetUserKeySerializer(), descr.GetUserKeySerializer());
        Assert.NotSame(descr.GetSerializer(), descr.GetSerializer());
    }

    [Fact]
    public void TestHashCodeAndEquals()
    {
        StateDescriptorTest.AssertEquality(
            stateId => new MapStateDescriptor<string, int>(stateId),
            stateId => new MapStateDescriptor<string, int>(
                stateId, StringSerializer.Instance, IntSerializer.Instance));
        StateDescriptorTest.AssertEquality(
            stateId => new MapStateDescriptor<string, int>(
                stateId, BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo),
            stateId => new MapStateDescriptor<string, int>(
                stateId, StringSerializer.Instance, IntSerializer.Instance));
    }
}
