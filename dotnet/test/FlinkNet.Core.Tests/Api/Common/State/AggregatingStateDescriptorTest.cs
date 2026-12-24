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
using FlinkNet.Api.Common.TypeUtils.Base;
using Xunit;

namespace FlinkNet.Tests.Api.Common.State;

public class AggregatingStateDescriptorTest
{
    [Fact]
    public void TestAggregatingStateDescriptor()
    {
        var aggregator = new HalfOfSum();

        var descr = new AggregatingStateDescriptor<int, long, double>(
            "testName", aggregator, LongSerializer.Instance);

        Assert.Equal("testName", descr.Name);
        Assert.Equal(StateDescriptor.StateType.Aggregating, descr.Type);
        Assert.Same(LongSerializer.Instance, descr.GetSerializer());
        Assert.Same(aggregator, descr.AggregateFunction);
        Assert.Same(
            aggregator,
            new AggregatingStateDescriptor<int, long, double>("testName", aggregator).AggregateFunction);
        Assert.Same(
            aggregator,
            new AggregatingStateDescriptor<int, long, double>(
                "testName", aggregator, BasicTypeInfo.LongTypeInfo).AggregateFunction);
    }

    [Fact]
    public void TestTypeInformation()
    {
        var descr = new AggregatingStateDescriptor<string, IList<string>, int>(
            "testName", new CountStrings(), StateDescriptorTest.ListTypeInfo);

        descr.InitializeSerializerUnlessSet(new ExecutionConfig());

        Assert.IsType<ListSerializer<string>>(descr.GetSerializer());
    }

    [Fact]
    public void TestHashCodeEquals()
    {
        var aggregator = new HalfOfSum();

        StateDescriptorTest.AssertEquality(
            name => new AggregatingStateDescriptor<int, long, double>(name, aggregator),
            name => new AggregatingStateDescriptor<int, long, double>(
                name, aggregator, LongSerializer.Instance));
        StateDescriptorTest.AssertEquality(
            name => new AggregatingStateDescriptor<int, long, double>(
                name, aggregator, BasicTypeInfo.LongTypeInfo),
            name => new AggregatingStateDescriptor<int, long, double>(
                name, aggregator, LongSerializer.Instance));
    }

    [Fact]
    public void TestNullFunction()
    {
        IAggregateFunction<int, long, double> aggregator = null!;

        Assert.Throws<ArgumentNullException>(
            "aggFunction", () => new AggregatingStateDescriptor<int, long, double>("testName", aggregator));
        Assert.Throws<ArgumentNullException>(
            "aggFunction",
            () => new AggregatingStateDescriptor<int, long, double>(
                "testName", aggregator, BasicTypeInfo.LongTypeInfo));
        Assert.Throws<ArgumentNullException>(
            "aggFunction",
            () => new AggregatingStateDescriptor<int, long, double>(
                "testName", aggregator, LongSerializer.Instance));
    }

    /// <summary>The accumulator has another type than the values and the result.</summary>
    internal sealed class HalfOfSum : IAggregateFunction<int, long, double>
    {
        public long CreateAccumulator() => 0;

        public long Add(int value, long accumulator) => accumulator + value;

        public double GetResult(long accumulator) => accumulator / 2.0;

        public long Merge(long a, long b) => a + b;
    }

    internal sealed class CountStrings : IAggregateFunction<string, IList<string>, int>
    {
        public IList<string> CreateAccumulator() => [];

        public IList<string> Add(string value, IList<string> accumulator) => [.. accumulator, value];

        public int GetResult(IList<string> accumulator) => accumulator.Count;

        public IList<string> Merge(IList<string> a, IList<string> b) => [.. a, .. b];
    }
}
