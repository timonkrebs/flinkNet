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
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Configuration;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;
using StateV2 = FlinkNet.Api.Common.State.V2;

namespace FlinkNet.Tests.Api.Common.Functions.Util;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the base class of runtime contexts.</summary>
public class RuntimeUDFContextTest
{
    [Fact]
    public void TestJobAndTask()
    {
        IRuntimeContext context = new TestRuntimeContext(cachedFiles: new Dictionary<string, Task<Path>>
        {
            ["file"] = Task.FromResult(new Path("/cached")),
        });

        Assert.Equal("job", context.GetJobInfo().JobName);
        Assert.Equal("task (2/2)#0", context.GetTaskInfo().TaskNameWithSubtasks);
        Assert.Equal("UNKNOWN", ((TestRuntimeContext)context).GetAllocationIDAsString());
        Assert.Equal("cached", context.GetDistributedCache().GetFile("file").Name);
        Assert.Same(context.GetMetricGroup(), context.GetMetricGroup());
        Assert.Empty(context.GetExternalResourceInfos("gpu"));
        Assert.False(context.CancellationToken.CanBeCanceled);
    }

    [Fact]
    public void TestExecutionConfig()
    {
        IRuntimeContext context = new TestRuntimeContext();
        Assert.False(context.IsObjectReuseEnabled);
        Assert.Empty(context.GetGlobalJobParameters());

        var configuration = new Configuration();
        configuration.Set(PipelineOptions.ObjectReuse, true);
        configuration.Set(
            PipelineOptions.GlobalJobParameters, new Dictionary<string, string> { ["country"] = "CH" });
        context = new TestRuntimeContext(new ExecutionConfig(configuration));
        Assert.True(context.IsObjectReuseEnabled);
        Assert.Equal("CH", context.GetGlobalJobParameters()["country"]);
        Assert.Throws<NotSupportedException>(
            () => ((IDictionary<string, string>)context.GetGlobalJobParameters())["country"] = "DE");
    }

    /// <summary>The serializer knows the classes that are registered in the configuration.</summary>
    [Fact]
    public void TestCreateSerializer()
    {
        TypeInformation<Animal> typeInfo = TypeInformation.Of<Animal>();
        var executionConfig = new ExecutionConfig();
        ((SerializerConfigImpl)executionConfig.SerializerConfig).RegisterPojoType(typeof(Dog));

        IRuntimeContext context = new TestRuntimeContext(executionConfig);

        Assert.Same(IntSerializer.Instance, context.CreateSerializer(BasicTypeInfo.IntTypeInfo));
        Assert.Equal(
            typeInfo.CreateSerializer(executionConfig.SerializerConfig), context.CreateSerializer(typeInfo));
        Assert.NotEqual(
            typeInfo.CreateSerializer(new SerializerConfigImpl()), context.CreateSerializer(typeInfo));
    }

    // ------------------------------------------------------------------------

    [Fact]
    public void TestAddAccumulator()
    {
        IRuntimeContext context = new TestRuntimeContext();
        var list = new ListAccumulator<string>();

        Assert.Null(context.GetAccumulator<string, List<string>>("list"));
        context.AddAccumulator("list", list);

        Assert.Same(list, context.GetAccumulator<string, List<string>>("list"));
        Assert.Throws<InvalidCastException>(() => context.GetAccumulator<string, string>("list"));
        var e = Assert.Throws<NotSupportedException>(() => context.AddAccumulator("list", new IntCounter()));
        Assert.Equal("The accumulator 'list' already exists and cannot be added.", e.Message);
        Assert.Same(list, context.GetAccumulator<string, List<string>>("list"));
    }

    [Fact]
    public void TestCounters()
    {
        IRuntimeContext context = new TestRuntimeContext();

        context.GetIntCounter("int").Add(1);
        context.GetIntCounter("int").Add(2);
        context.GetLongCounter("long").Add(3);
        context.GetDoubleCounter("double").Add(0.5);
        context.GetHistogram("histogram").Add(4);

        Assert.Equal(3, context.GetIntCounter("int").LocalValue);
        Assert.Equal(3, context.GetLongCounter("long").LocalValue);
        Assert.Equal(0.5, context.GetDoubleCounter("double").LocalValue);
        Assert.Equal("{4=1}", context.GetHistogram("histogram").ToString());
        Assert.Same(context.GetIntCounter("int"), context.GetAccumulator<int, int>("int"));
    }

    [Fact]
    public void TestCounterOfOtherType()
    {
        IRuntimeContext context = new TestRuntimeContext();
        context.GetIntCounter("n");

        var e = Assert.Throws<NotSupportedException>(() => context.GetLongCounter("n"));

        Assert.Equal(
            "The accumulator object 'n' was created with two different types: "
                + "FlinkNet.Api.Common.Accumulators.IntCounter and "
                + "FlinkNet.Api.Common.Accumulators.LongCounter",
            e.Message);
    }

    // ------------------------------------------------------------------------

    [Fact]
    public void TestStateNeedsKeyedStream()
    {
        IRuntimeContext context = new TestRuntimeContext();
        var average = new Average();

        AssertNotKeyed(() => context.GetState(new ValueStateDescriptor<int>("n")));
        AssertNotKeyed(() => context.GetListState(new ListStateDescriptor<int>("n")));
        AssertNotKeyed(
            () => context.GetReducingState(new ReducingStateDescriptor<int>("n", (a, b) => a + b)));
        AssertNotKeyed(() => context.GetAggregatingState(
            new AggregatingStateDescriptor<int, Tuple2<long, int>, double>("n", average)));
        AssertNotKeyed(() => context.GetMapState(new MapStateDescriptor<int, int>("n")));

        AssertNotKeyed(() => context.GetState(new StateV2.ValueStateDescriptor<int>("n")));
        AssertNotKeyed(() => context.GetListState(new StateV2.ListStateDescriptor<int>("n")));
        AssertNotKeyed(
            () => context.GetReducingState(new StateV2.ReducingStateDescriptor<int>("n", (a, b) => a + b)));
        AssertNotKeyed(() => context.GetAggregatingState(
            new StateV2.AggregatingStateDescriptor<int, Tuple2<long, int>, double>("n", average)));
        AssertNotKeyed(() => context.GetMapState(new StateV2.MapStateDescriptor<int, int>("n")));

        static void AssertNotKeyed(Func<object> getState) =>
            Assert.Equal(
                "This state is only accessible by functions executed on a KeyedStream",
                Assert.Throws<NotSupportedException>(getState).Message);
    }

    private sealed class Average : RichAggregateFunction<int, Tuple2<long, int>, double>
    {
        public override Tuple2<long, int> CreateAccumulator() => Tuple2.Of(0L, 0);

        public override Tuple2<long, int> Add(int value, Tuple2<long, int> accumulator) =>
            Tuple2.Of(accumulator.F0 + value, accumulator.F1 + 1);

        public override double GetResult(Tuple2<long, int> accumulator) =>
            (double)accumulator.F0 / accumulator.F1;

        public override Tuple2<long, int> Merge(Tuple2<long, int> a, Tuple2<long, int> b) =>
            Tuple2.Of(a.F0 + b.F0, a.F1 + b.F1);
    }

    public class Animal
    {
        public string? Name;
    }

    public class Dog : Animal;
}
