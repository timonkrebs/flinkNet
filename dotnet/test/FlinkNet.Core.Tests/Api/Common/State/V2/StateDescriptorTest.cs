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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Types;
using Xunit;
using StateDescriptor = FlinkNet.Api.Common.State.V2.StateDescriptor;

namespace FlinkNet.Tests.Api.Common.State.V2;

/// <summary>Tests for the common/shared functionality of
/// <see cref="FlinkNet.Api.Common.State.V2.StateDescriptor{T}"/>.</summary>
public class StateDescriptorTest
{
    /// <summary>
    /// FLINK-6775, tests that the returned serializer is duplicated. This allows to share the state
    /// descriptor across threads.
    /// </summary>
    [Fact]
    public void TestSerializerDuplication()
    {
        // we need a serializer that actually duplicates for testing (a stateful one)
        var descr = new TestStateDescriptor<IntValue>(
            "foobar", State.StateDescriptorTest.CreateStatefulSerializer());

        TypeSerializer<IntValue> serializerA = descr.GetSerializer();
        TypeSerializer<IntValue> serializerB = descr.GetSerializer();

        // check that the retrieved serializers are not the same
        Assert.NotSame(serializerA, serializerB);
        Assert.NotSame(serializerA, ((StateDescriptor)descr).GetSerializer());
    }

    [Fact]
    public void TestInitializeSerializer()
    {
        AssertInitialization(new TestStateDescriptor<string>("test"));
        AssertInitialization(new TestStateDescriptor<string>("test", BasicTypeInfo.StringTypeInfo));

        static void AssertInitialization(TestStateDescriptor<string> descr)
        {
            Assert.Same(BasicTypeInfo.StringTypeInfo, descr.TypeInformation);
            Assert.False(descr.IsSerializerInitialized);
            var e = Assert.Throws<InvalidOperationException>(descr.GetSerializer);
            Assert.Equal("Serializer not yet initialized.", e.Message);

            descr.InitializeSerializerUnlessSet(new ExecutionConfig());

            Assert.True(descr.IsSerializerInitialized);
            Assert.IsType<StringSerializer>(descr.GetSerializer());
        }
    }

    [Fact]
    public void TestInitializeWithSerializer()
    {
        var descr = new TestStateDescriptor<string>("test", StringSerializer.Instance);

        Assert.True(descr.IsSerializerInitialized);
        Assert.Null(descr.TypeInformation);
        Assert.Same(StringSerializer.Instance, descr.GetSerializer());
    }

    [Fact]
    public void TestInitializeSerializerWithFactory()
    {
        var descr = new TestStateDescriptor<string>("test");
        var factory = new NullableSerializerFactory();

        descr.InitializeSerializerUnlessSet(factory);

        Assert.Equal(factory.CreateSerializer(BasicTypeInfo.StringTypeInfo), descr.GetSerializer());
    }

    [Fact]
    public void TestUnsupportedType()
    {
        var e = Assert.Throws<InvalidTypesException>(() => new TestStateDescriptor<object>("test"));
        Assert.StartsWith(
            "Cannot create type information for type 'System.Object' in"
                + $" '{typeof(TestStateDescriptor<object>)}'",
            e.Message);
    }

    [Fact]
    public void TestHashCodeAndEquals()
    {
        AssertEquality(
            stateId => new TestStateDescriptor<string>(stateId),
            stateId => new TestStateDescriptor<string>(stateId, StringSerializer.Instance));
    }

    [Fact]
    public void TestEqualsSameNameAndTypeDifferentClass()
    {
        const string stateId = "test name";

        Assert.False(
            new TestStateDescriptor<string>(stateId).Equals(new OtherTestStateDescriptor<string>(stateId)));
    }

    /// <summary>In Java, these are descriptors of the same class.</summary>
    [Fact]
    public void TestEqualsSameNameDifferentType()
    {
        const string stateId = "test name";

        Assert.False(
            new TestStateDescriptor<string>(stateId).Equals(new TestStateDescriptor<int>(stateId)));
    }

    [Fact]
    public void TestStateTtlConfig()
    {
        var stateDescriptor = new TestStateDescriptor<int>("test-state", BasicTypeInfo.IntTypeInfo);
        Assert.False(stateDescriptor.TtlConfig.IsEnabled);

        stateDescriptor.EnableTimeToLive(StateTtlConfig.NewBuilder(TimeSpan.FromMinutes(60)).Build());
        Assert.True(stateDescriptor.TtlConfig.IsEnabled);

        stateDescriptor.EnableTimeToLive(StateTtlConfig.Disabled);
        Assert.False(stateDescriptor.TtlConfig.IsEnabled);
    }

    [Fact]
    public void TestToString()
    {
        var descr = new TestStateDescriptor<string>("test");
        Assert.Equal(
            $"TestStateDescriptor{{stateId=test, typeSerializer=null, ttlConfig={StateTtlConfig.Disabled}}}",
            descr.ToString());

        descr.InitializeSerializerUnlessSet(new ExecutionConfig());
        Assert.Contains($", typeSerializer={StringSerializer.Instance}, ", descr.ToString());
    }

    [Fact]
    public void TestNullArguments()
    {
        var descr = new TestStateDescriptor<string>("test");

        Assert.Throws<ArgumentNullException>("stateId", () => new TestStateDescriptor<string>(null!));
        Assert.Throws<ArgumentNullException>(
            "stateId", () => new TestStateDescriptor<string>(null!, StringSerializer.Instance));
        Assert.Throws<ArgumentNullException>(
            "stateId", () => new TestStateDescriptor<string>(null!, BasicTypeInfo.StringTypeInfo));
        Assert.Throws<ArgumentNullException>(
            "serializer", () => new TestStateDescriptor<string>("test", (TypeSerializer<string>)null!));
        Assert.Throws<ArgumentNullException>(
            "typeInfo", () => new TestStateDescriptor<string>("test", (TypeInformation<string>)null!));
        Assert.Throws<ArgumentNullException>("ttlConfig", () => descr.EnableTimeToLive(null!));
        Assert.Throws<ArgumentNullException>(
            "executionConfig", () => descr.InitializeSerializerUnlessSet((ExecutionConfig)null!));
        Assert.Throws<ArgumentNullException>(
            "serializerFactory", () => descr.InitializeSerializerUnlessSet((ISerializerFactory)null!));
    }

    // ------------------------------------------------------------------------
    //  Mock implementations and test types
    // ------------------------------------------------------------------------

    /// <summary>Checks the equality of descriptors with initialized and uninitialized
    /// serializers.</summary>
    internal static void AssertEquality(
        Func<string, StateDescriptor> create, Func<string, StateDescriptor> createWithSerializer)
    {
        const string stateId = "testName";
        StateDescriptor original = create(stateId);
        StateDescriptor same = create(stateId);
        StateDescriptor sameBySerializer = createWithSerializer(stateId);

        Assert.Equal(original.GetHashCode(), same.GetHashCode());
        Assert.Equal(original.GetHashCode(), sameBySerializer.GetHashCode());

        Assert.Equal(original, same);
        Assert.Equal(original, sameBySerializer);

        // equality with an initialized
        same.InitializeSerializerUnlessSet(new ExecutionConfig());
        Assert.Equal(original, same);
        Assert.Equal(original.GetHashCode(), same.GetHashCode());

        Assert.False(original.Equals(create("otherName")));
        Assert.False(original.Equals(null));
        Assert.False(original.Equals(stateId));
    }

    private class TestStateDescriptor<T> : FlinkNet.Api.Common.State.V2.StateDescriptor<T>
    {
        public TestStateDescriptor(string stateId, TypeInformation<T> typeInfo)
            : base(stateId, typeInfo)
        {
        }

        public TestStateDescriptor(string stateId, TypeSerializer<T> serializer)
            : base(stateId, serializer)
        {
        }

        public TestStateDescriptor(string stateId)
            : base(stateId)
        {
        }

        public override StateType Type => StateType.Value;
    }

    private sealed class OtherTestStateDescriptor<T>(string stateId)
        : FlinkNet.Api.Common.State.V2.StateDescriptor<T>(stateId)
    {
        public override StateType Type => StateType.Value;
    }
}
