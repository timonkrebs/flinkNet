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
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.TypeUtils.Runtime;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Types;
using Microsoft.Extensions.Logging;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.State;

/// <summary>Tests for the common/shared functionality of
/// <see cref="StateDescriptor{TState, T}"/>.</summary>
public class StateDescriptorTest
{
    // ------------------------------------------------------------------------
    //  Tests for serializer initialization
    // ------------------------------------------------------------------------

    [Fact]
    public void TestInitializeWithSerializer()
    {
        TypeSerializer<IntValue> serializer = CreateStatefulSerializer();
        var descr = new TestStateDescriptor<IntValue>("test", serializer);

        Assert.True(descr.IsSerializerInitialized);
        Assert.Same(serializer, descr.OriginalSerializer);

        // this should not have any effect
        descr.InitializeSerializerUnlessSet(new ExecutionConfig());

        Assert.True(descr.IsSerializerInitialized);
        Assert.Same(serializer, descr.OriginalSerializer);
        Assert.Equal(serializer, descr.GetSerializer());
    }

    [Fact]
    public void TestInitializeSerializer()
    {
        AssertInitialization(new TestStateDescriptor<string>("test"));
        AssertInitialization(new TestStateDescriptor<string>("test", BasicTypeInfo.StringTypeInfo));

        static void AssertInitialization(TestStateDescriptor<string> descr)
        {
            Assert.False(descr.IsSerializerInitialized);
            var e = Assert.Throws<InvalidOperationException>(descr.GetSerializer);
            Assert.Equal("Serializer not yet initialized.", e.Message);

            descr.InitializeSerializerUnlessSet(new ExecutionConfig());

            Assert.True(descr.IsSerializerInitialized);
            Assert.IsType<StringSerializer>(descr.GetSerializer());
        }
    }

    [Fact]
    public void TestInitializeSerializerWithCustomConfig()
    {
        var config = new ExecutionConfig();
        ((SerializerConfigImpl)config.SerializerConfig).RegisterPojoType(typeof(SubPojo));
        var descr = new TestStateDescriptor<Pojo>("test");

        descr.InitializeSerializerUnlessSet(config);

        // the serializer carries the registration
        var serializer = Assert.IsType<PojoSerializer<Pojo>>(descr.GetSerializer());
        Assert.Single(serializer.RegisteredSubclasses);
    }

    /// <summary>
    /// FLINK-6775, tests that the returned serializer is duplicated. This allows to share the state
    /// descriptor across threads.
    /// </summary>
    [Fact]
    public void TestSerializerDuplication()
    {
        // we need a serializer that actually duplicates for testing (a stateful one)
        var descr = new TestStateDescriptor<IntValue>("foobar", CreateStatefulSerializer());

        TypeSerializer<IntValue> serializerA = descr.GetSerializer();
        TypeSerializer<IntValue> serializerB = descr.GetSerializer();

        // check that the retrieved serializers are not the same
        Assert.NotSame(serializerA, serializerB);
        Assert.NotSame(serializerA, ((StateDescriptor)descr).GetSerializer());
    }

    [Fact]
    public async Task TestSerializerLazyInitializeInParallel()
    {
        const int threadNumber = 20;
        // use a POJO, whose type information creates a new serializer for every call
        var descr = new TestStateDescriptor<Pojo>("testSerializerLazyInitializeInParallel");
        using var factory = new WaitingSerializerFactory(threadNumber);
        using var logged = new LoggerAuditing(
            typeof(FlinkNet.Api.Common.State.V2.StateSerializerReference<Pojo>), LogLevel.Trace);

        // a task for long operations has its own thread
        Task<TypeSerializer<Pojo>>[] tasks = Enumerable.Range(0, threadNumber)
            .Select(_ => Task.Factory.StartNew(
                () =>
                {
                    descr.InitializeSerializerUnlessSet(factory);
                    return descr.OriginalSerializer;
                },
                TaskCreationOptions.LongRunning))
            .ToArray();
        TypeSerializer<Pojo>[] serializers = await Task.WhenAll(tasks);

        Assert.Equal(threadNumber, factory.Serializers);
        Assert.All(serializers, serializer => Assert.Same(descr.OriginalSerializer, serializer));
        // every thread but the first one, and maybe threads of other tests
        var message = new LogEvent(
            LogLevel.Debug, "Someone else beat us at initializing the serializer.", null);
        Assert.InRange(logged.Events.Count(message.Equals), threadNumber - 1, int.MaxValue);
    }

    /// <summary>The types that Java's constructor with a class accepts, and nullable ones.</summary>
    [Fact]
    public void TestAutomaticTypeInformation()
    {
        AssertSameFormat(new TestStateDescriptor<int?>("test"), IntSerializer.Instance, 42);
        AssertSameFormat(new TestStateDescriptor<long?>("test"), LongSerializer.Instance, 42);
        AssertSameFormat(new TestStateDescriptor<int>("test"), IntSerializer.Instance, 42);

        static void AssertSameFormat<T, TNotNull>(
            TestStateDescriptor<T> descr, TypeSerializer<TNotNull> expected, TNotNull value)
        {
            descr.InitializeSerializerUnlessSet(new ExecutionConfig());
            TypeSerializer<T> serializer = descr.GetSerializer();
            var typedValue = (T)(object)value!;

            byte[] data = Write(serializer, typedValue);

            Assert.Equal(Write(expected, value), data);
            Assert.Equal(typedValue, Read(serializer, data));
        }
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

    // ------------------------------------------------------------------------
    //  Test hashCode() and equals()
    // ------------------------------------------------------------------------

    [Fact]
    public void TestHashCodeAndEquals()
    {
        AssertEquality(
            name => new TestStateDescriptor<string>(name),
            name => new TestStateDescriptor<string>(name, StringSerializer.Instance));
    }

    [Fact]
    public void TestEqualsSameNameAndTypeDifferentClass()
    {
        const string name = "test name";

        Assert.False(
            new TestStateDescriptor<string>(name).Equals(new OtherTestStateDescriptor<string>(name)));
    }

    /// <summary>In Java, these are descriptors of the same class.</summary>
    [Fact]
    public void TestEqualsSameNameDifferentType()
    {
        const string name = "test name";

        Assert.False(new TestStateDescriptor<string>(name).Equals(new TestStateDescriptor<int>(name)));
        Assert.False(new TestStateDescriptor<int?>(name).Equals(new TestStateDescriptor<int>(name)));
    }

    // ------------------------------------------------------------------------
    //  Other tests
    // ------------------------------------------------------------------------

    [Fact]
    public void TestStateTtlConfig()
    {
        var stateDescriptor = new ValueStateDescriptor<int>("test-state", IntSerializer.Instance);
        Assert.False(stateDescriptor.TtlConfig.IsEnabled);

        stateDescriptor.EnableTimeToLive(StateTtlConfig.NewBuilder(TimeSpan.FromMinutes(60)).Build());
        Assert.True(stateDescriptor.TtlConfig.IsEnabled);

        stateDescriptor.EnableTimeToLive(StateTtlConfig.Disabled);
        Assert.False(stateDescriptor.TtlConfig.IsEnabled);
    }

    /// <summary>The numbers of the types are serialized (Java's
    /// <c>SerializationProxiesTest.testFixTypeOrder</c>).</summary>
    [Fact]
    public void TestFixTypeOrder()
    {
        // ensure all elements are covered
        Assert.Equal(7, Enum.GetValues<StateDescriptor.StateType>().Length);
        // fix the order of elements to keep serialization format stable
        Assert.Equal(0, (int)StateDescriptor.StateType.Unknown);
        Assert.Equal(1, (int)StateDescriptor.StateType.Value);
        Assert.Equal(2, (int)StateDescriptor.StateType.List);
        Assert.Equal(3, (int)StateDescriptor.StateType.Reducing);
        Assert.Equal(4, (int)StateDescriptor.StateType.Folding);
        Assert.Equal(5, (int)StateDescriptor.StateType.Aggregating);
        Assert.Equal(6, (int)StateDescriptor.StateType.Map);
    }

    [Fact]
    public void TestToString()
    {
        var descr = new ValueStateDescriptor<string>("test");
        Assert.Equal("ValueStateDescriptor{name=test, serializer=null}", descr.ToString());

        descr.InitializeSerializerUnlessSet(new ExecutionConfig());
        Assert.Equal(
            $"ValueStateDescriptor{{name=test, serializer={StringSerializer.Instance}}}", descr.ToString());
    }

    [Fact]
    public void TestNullArguments()
    {
        var descr = new TestStateDescriptor<string>("test");

        Assert.Throws<ArgumentNullException>("name", () => new TestStateDescriptor<string>(null!));
        Assert.Throws<ArgumentNullException>(
            "name", () => new TestStateDescriptor<string>(null!, StringSerializer.Instance));
        Assert.Throws<ArgumentNullException>(
            "name", () => new TestStateDescriptor<string>(null!, BasicTypeInfo.StringTypeInfo));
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

    /// <summary>Another type information than the automatic one, which also takes null.</summary>
    internal static readonly TypeInformation<IList<string>> ListTypeInfo =
        new ListTypeInfo<string>(BasicTypeInfo.StringTypeInfo);

    internal static TypeSerializer<IntValue> CreateStatefulSerializer() =>
        new RecordingSerializer<IntValue>((value, number) => value.SetValue(number));

    /// <summary>Checks the equality of descriptors with initialized and uninitialized
    /// serializers.</summary>
    internal static void AssertEquality(
        Func<string, StateDescriptor> create, Func<string, StateDescriptor> createWithSerializer)
    {
        const string name = "testName";
        StateDescriptor original = create(name);
        StateDescriptor same = create(name);
        StateDescriptor sameBySerializer = createWithSerializer(name);

        // test that GetHashCode() works on state descriptors with initialized and uninitialized
        // serializers
        Assert.Equal(original.GetHashCode(), same.GetHashCode());
        Assert.Equal(original.GetHashCode(), sameBySerializer.GetHashCode());

        Assert.Equal(original, same);
        Assert.Equal(original, sameBySerializer);

        // equality with an initialized
        same.InitializeSerializerUnlessSet(new ExecutionConfig());
        Assert.Equal(original, same);
        Assert.Equal(original.GetHashCode(), same.GetHashCode());

        original.InitializeSerializerUnlessSet(new ExecutionConfig());
        Assert.Equal(original, same);

        Assert.False(original.Equals(create("otherName")));
        Assert.False(original.Equals(null));
        Assert.False(original.Equals(name));
    }

    /// <summary>Creates a serializer once all threads want to have one.</summary>
    internal sealed class WaitingSerializerFactory(int threadNumber) : ISerializerFactory, IDisposable
    {
        private readonly Barrier _barrier = new(threadNumber);
        private int _serializers;

        /// <summary>The number of serializers created so far.</summary>
        public int Serializers => _serializers;

        public TypeSerializer<T> CreateSerializer<T>(TypeInformation<T> typeInformation)
        {
            Interlocked.Increment(ref _serializers);
            _barrier.SignalAndWait(TimeSpan.FromSeconds(10));
            return typeInformation.CreateSerializer(new SerializerConfigImpl());
        }

        public void Dispose() => _barrier.Dispose();
    }

    public class Pojo
    {
        public int Id { get; set; }
    }

    public class SubPojo : Pojo
    {
        public string? Name { get; set; }
    }

    private class TestStateDescriptor<T> : StateDescriptor<IState, T>
    {
        public TestStateDescriptor(string name, TypeSerializer<T> serializer)
            : base(name, serializer)
        {
        }

        public TestStateDescriptor(string name, TypeInformation<T> typeInfo)
            : base(name, typeInfo)
        {
        }

        public TestStateDescriptor(string name)
            : base(name)
        {
        }

        public override StateType Type => StateType.Value;
    }

    private sealed class OtherTestStateDescriptor<T>(string name) : StateDescriptor<IState, T>(name)
    {
        public override StateType Type => StateType.Value;
    }
}
