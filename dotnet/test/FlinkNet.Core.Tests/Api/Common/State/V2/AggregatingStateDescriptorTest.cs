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

public class AggregatingStateDescriptorTest
{
    private static readonly IAggregateFunction<int, long, double> Aggregator =
        new State.AggregatingStateDescriptorTest.HalfOfSum();

    [Fact]
    public void TestAggregatingStateDescriptor()
    {
        var descr = new AggregatingStateDescriptor<int, long, double>(
            "testName", Aggregator, LongSerializer.Instance);

        Assert.Equal("testName", descr.StateId);
        Assert.Equal(StateDescriptor.StateType.Aggregating, descr.Type);
        Assert.Same(LongSerializer.Instance, descr.GetSerializer());
        Assert.Same(Aggregator, descr.AggregateFunction);
        Assert.Same(
            Aggregator,
            new AggregatingStateDescriptor<int, long, double>("testName", Aggregator).AggregateFunction);
        Assert.Same(
            Aggregator,
            new AggregatingStateDescriptor<int, long, double>(
                "testName", Aggregator, BasicTypeInfo.LongTypeInfo).AggregateFunction);
    }

    [Fact]
    public void TestTypeInformation()
    {
        var descr = new AggregatingStateDescriptor<string, IList<string>, int>(
            "testName",
            new State.AggregatingStateDescriptorTest.CountStrings(),
            State.StateDescriptorTest.ListTypeInfo);

        Assert.Same(State.StateDescriptorTest.ListTypeInfo, descr.TypeInformation);
    }

    [Fact]
    public void TestHashCodeAndEquals()
    {
        StateDescriptorTest.AssertEquality(
            stateId => new AggregatingStateDescriptor<int, long, double>(stateId, Aggregator),
            stateId => new AggregatingStateDescriptor<int, long, double>(
                stateId, Aggregator, LongSerializer.Instance));
        StateDescriptorTest.AssertEquality(
            stateId => new AggregatingStateDescriptor<int, long, double>(
                stateId, Aggregator, BasicTypeInfo.LongTypeInfo),
            stateId => new AggregatingStateDescriptor<int, long, double>(
                stateId, Aggregator, LongSerializer.Instance));
    }

    [Fact]
    public void TestNullFunction()
    {
        IAggregateFunction<int, long, double> aggregator = null!;

        Assert.Throws<ArgumentNullException>(
            "aggregateFunction",
            () => new AggregatingStateDescriptor<int, long, double>("testName", aggregator));
        Assert.Throws<ArgumentNullException>(
            "aggregateFunction",
            () => new AggregatingStateDescriptor<int, long, double>(
                "testName", aggregator, BasicTypeInfo.LongTypeInfo));
        Assert.Throws<ArgumentNullException>(
            "aggregateFunction",
            () => new AggregatingStateDescriptor<int, long, double>(
                "testName", aggregator, LongSerializer.Instance));
    }
}
