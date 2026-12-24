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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State.V2;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils.Base;
using Xunit;

namespace FlinkNet.Tests.Api.Common.State.V2;

public class ReducingStateDescriptorTest
{
    private static readonly IReduceFunction<int> Reducer =
        new State.ReducingStateDescriptorTest.FirstValue<int>();

    [Fact]
    public void TestReducingStateDescriptor()
    {
        var descr = new ReducingStateDescriptor<int>("testName", Reducer, IntSerializer.Instance);

        Assert.Equal("testName", descr.StateId);
        Assert.Equal(StateDescriptor.StateType.Reducing, descr.Type);
        Assert.Same(IntSerializer.Instance, descr.GetSerializer());
        Assert.Same(Reducer, descr.ReduceFunction);
        Assert.Same(Reducer, new ReducingStateDescriptor<int>("testName", Reducer).ReduceFunction);
        Assert.Same(
            Reducer,
            new ReducingStateDescriptor<int>(
                "testName", Reducer, BasicTypeInfo.IntTypeInfo).ReduceFunction);
    }

    /// <summary>Java does not check this.</summary>
    [Fact]
    public void TestRichFunctionIsRejected()
    {
        var reducer = new State.ReducingStateDescriptorTest.RichFirstValue();

        State.ReducingStateDescriptorTest.AssertRejected(
            () => new ReducingStateDescriptor<int>("testName", reducer));
        State.ReducingStateDescriptorTest.AssertRejected(
            () => new ReducingStateDescriptor<int>("testName", reducer, BasicTypeInfo.IntTypeInfo));
        State.ReducingStateDescriptorTest.AssertRejected(
            () => new ReducingStateDescriptor<int>("testName", reducer, IntSerializer.Instance));
    }

    [Fact]
    public void TestTypeInformation()
    {
        TypeInformation<IList<string>> typeInfo = State.StateDescriptorTest.ListTypeInfo;
        var reducer = new State.ReducingStateDescriptorTest.FirstValue<IList<string>>();

        Assert.Same(
            typeInfo,
            new ReducingStateDescriptor<IList<string>>("testName", reducer, typeInfo).TypeInformation);
        Assert.Same(
            typeInfo,
            new ReducingStateDescriptor<IList<string>>("testName", (a, b) => a, typeInfo).TypeInformation);
    }

    [Fact]
    public void TestHashCodeAndEquals()
    {
        StateDescriptorTest.AssertEquality(
            stateId => new ReducingStateDescriptor<int>(stateId, Reducer),
            stateId => new ReducingStateDescriptor<int>(stateId, Reducer, IntSerializer.Instance));
        StateDescriptorTest.AssertEquality(
            stateId => new ReducingStateDescriptor<int>(stateId, Reducer, BasicTypeInfo.IntTypeInfo),
            stateId => new ReducingStateDescriptor<int>(stateId, Reducer, IntSerializer.Instance));
    }

    /// <summary>In Java, a lambda expression is a <c>ReduceFunction</c>.</summary>
    [Fact]
    public void TestLambdaExpression()
    {
        var automatic = new ReducingStateDescriptor<int>("testName", (a, b) => a - b);
        var withTypeInfo = new ReducingStateDescriptor<int>(
            "testName", (a, b) => a - b, BasicTypeInfo.IntTypeInfo);
        var withSerializer = new ReducingStateDescriptor<int>(
            "testName", (a, b) => a - b, IntSerializer.Instance);

        Assert.All(
            [automatic, withTypeInfo, withSerializer],
            descr =>
            {
                Assert.Equal("testName", descr.StateId);
                Assert.Equal(3, descr.ReduceFunction.Reduce(5, 2));
            });
        Assert.Same(BasicTypeInfo.IntTypeInfo, automatic.TypeInformation);
        Assert.Same(BasicTypeInfo.IntTypeInfo, withTypeInfo.TypeInformation);
        Assert.Same(IntSerializer.Instance, withSerializer.GetSerializer());
    }

    [Fact]
    public void TestNullFunction()
    {
        IReduceFunction<int> reducer = null!;

        Assert.Throws<ArgumentNullException>(
            "reduceFunction", () => new ReducingStateDescriptor<int>("testName", reducer));
        Assert.Throws<ArgumentNullException>(
            "reduceFunction",
            () => new ReducingStateDescriptor<int>("testName", reducer, BasicTypeInfo.IntTypeInfo));
        Assert.Throws<ArgumentNullException>(
            "reduceFunction",
            () => new ReducingStateDescriptor<int>("testName", reducer, IntSerializer.Instance));
    }
}
