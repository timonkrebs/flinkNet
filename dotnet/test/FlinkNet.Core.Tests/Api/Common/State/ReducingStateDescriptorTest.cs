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

namespace FlinkNet.Tests.Api.Common.State;

public class ReducingStateDescriptorTest
{
    [Fact]
    public void TestReducingStateDescriptor()
    {
        var reducer = new FirstValue<IntValue>();
        TypeSerializer<IntValue> serializer = StateDescriptorTest.CreateStatefulSerializer();

        var descr = new ReducingStateDescriptor<IntValue>("testName", reducer, serializer);

        Assert.Equal("testName", descr.Name);
        Assert.Equal(StateDescriptor.StateType.Reducing, descr.Type);
        Assert.Equal(serializer, descr.GetSerializer());
        Assert.Same(reducer, descr.ReduceFunction);
        Assert.Same(reducer, new ReducingStateDescriptor<IntValue>("testName", reducer).ReduceFunction);
        Assert.Same(
            reducer,
            new ReducingStateDescriptor<IntValue>(
                "testName", reducer, TypeInformation.Of<IntValue>()).ReduceFunction);
    }

    [Fact]
    public void TestTypeInformation()
    {
        AssertUsed(new ReducingStateDescriptor<IList<string>>(
            "testName", new FirstValue<IList<string>>(), StateDescriptorTest.ListTypeInfo));
        AssertUsed(new ReducingStateDescriptor<IList<string>>(
            "testName", (a, b) => a, StateDescriptorTest.ListTypeInfo));

        static void AssertUsed(ReducingStateDescriptor<IList<string>> descr)
        {
            descr.InitializeSerializerUnlessSet(new ExecutionConfig());
            Assert.IsType<ListSerializer<string>>(descr.GetSerializer());
        }
    }

    [Fact]
    public void TestHashCodeEquals()
    {
        var reducer = new FirstValue<string>();

        StateDescriptorTest.AssertEquality(
            name => new ReducingStateDescriptor<string>(name, reducer),
            name => new ReducingStateDescriptor<string>(name, reducer, StringSerializer.Instance));
        StateDescriptorTest.AssertEquality(
            name => new ReducingStateDescriptor<string>(name, reducer, BasicTypeInfo.StringTypeInfo),
            name => new ReducingStateDescriptor<string>(name, reducer, StringSerializer.Instance));
    }

    /// <summary>In Java, a lambda expression is a <c>ReduceFunction</c>.</summary>
    [Fact]
    public void TestLambdaExpression()
    {
        AssertSubtracts(new ReducingStateDescriptor<int>("testName", (a, b) => a - b));
        AssertSubtracts(new ReducingStateDescriptor<int>(
            "testName", (a, b) => a - b, BasicTypeInfo.IntTypeInfo));
        AssertSubtracts(new ReducingStateDescriptor<int>(
            "testName", (a, b) => a - b, IntSerializer.Instance));

        static void AssertSubtracts(ReducingStateDescriptor<int> descr)
        {
            Assert.Equal("testName", descr.Name);
            Assert.Equal(3, descr.ReduceFunction.Reduce(5, 2));
            descr.InitializeSerializerUnlessSet(new ExecutionConfig());
            Assert.Same(IntSerializer.Instance, descr.GetSerializer());
        }
    }

    [Fact]
    public void TestNullFunction()
    {
        IReduceFunction<int> reducer = null!;
        Func<int, int, int> lambda = null!;

        Assert.Throws<ArgumentNullException>(
            "reduceFunction", () => new ReducingStateDescriptor<int>("testName", reducer));
        Assert.Throws<ArgumentNullException>(
            "reduceFunction",
            () => new ReducingStateDescriptor<int>("testName", reducer, BasicTypeInfo.IntTypeInfo));
        Assert.Throws<ArgumentNullException>(
            "reduceFunction",
            () => new ReducingStateDescriptor<int>("testName", reducer, IntSerializer.Instance));
        Assert.Throws<ArgumentNullException>(
            "reduceFunction", () => new ReducingStateDescriptor<int>("testName", lambda));
    }

    /// <summary>In Java, only the constructor with a class checks this.</summary>
    [Fact]
    public void TestRichFunctionIsRejected()
    {
        var reducer = new RichFirstValue();

        AssertRejected(() => new ReducingStateDescriptor<int>("testName", reducer));
        AssertRejected(
            () => new ReducingStateDescriptor<int>("testName", reducer, BasicTypeInfo.IntTypeInfo));
        AssertRejected(
            () => new ReducingStateDescriptor<int>("testName", reducer, IntSerializer.Instance));
    }

    internal static void AssertRejected(Func<object> createDescriptor) =>
        Assert.Equal(
            "ReduceFunction of ReducingState can not be a RichFunction.",
            Assert.Throws<NotSupportedException>(createDescriptor).Message);

    internal sealed class RichFirstValue : RichReduceFunction<int>
    {
        public override int Reduce(int value1, int value2) => value1;
    }

    internal sealed class FirstValue<T> : IReduceFunction<T>
    {
        public T Reduce(T value1, T value2) => value1;
    }
}
