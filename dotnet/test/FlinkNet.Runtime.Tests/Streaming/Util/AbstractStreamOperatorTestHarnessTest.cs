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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>Tests for <see cref="AbstractStreamOperatorTestHarness{TOut}"/>.</summary>
public class AbstractStreamOperatorTestHarnessTest
{
    [Fact]
    public void TestInitializeAfterOpenning()
    {
        using var result = new AbstractStreamOperatorTestHarness<int>(new EmptyOperator());
        result.Setup();
        result.Open();

        var exception = Assert.Throws<InvalidOperationException>(
            () => result.InitializeState(new OperatorSubtaskState()));

        Assert.StartsWith("TestHarness has already been initialized.", exception.Message);
    }

    [Fact]
    public void TestSetTtlTimeProvider()
    {
        var @operator = new EmptyOperator();
        using var result = new AbstractStreamOperatorTestHarness<int>(@operator);
        result.StreamConfig.SetStateKeySerializer(IntSerializer.Instance);

        TimeSpan timeToLive = TimeSpan.FromHours(1);
        result.InitializeState(new OperatorSubtaskState());
        result.Open();

        var stateDescriptor = new ValueStateDescriptor<string>("test", StringSerializer.Instance);
        stateDescriptor.EnableTimeToLive(StateTtlConfig.NewBuilder(timeToLive).Build());
        IKeyedStateBackend<int> keyedStateBackend = @operator.GetKeyedStateBackend<int>()!;
        IValueState<string> state = keyedStateBackend.GetPartitionedState(
            VoidNamespace.Instance, VoidNamespaceSerializer.Instance, stateDescriptor);

        keyedStateBackend.SetCurrentKey(1);
        result.StateTtlProcessingTime = 0L;
        state.Update("42");
        Assert.Equal("42", state.Value());

        result.StateTtlProcessingTime = (long)timeToLive.TotalMilliseconds + 1;
        Assert.Null(state.Value());
    }

    [Fact]
    public void TestSideOutputTypeInformation()
    {
        int[] probe = [12];

        var outputTag = new OutputTag<int[]>("test");

        using var result = new OneInputStreamOperatorTestHarness<int[], int>(
            new ProcessOperator<int[], int>(new SideOutputTypeInformationTestFunction(outputTag)));

        result.Setup();
        result.Open();
        result.ProcessElement(probe, 1000);

        // verify that AbstractStreamOperatorTestHarness copied the element with the serializer from OutputTag
        int[] sideOutput = Assert.Single(result.GetSideOutput(outputTag)!).Value;
        Assert.Equal(probe, sideOutput);
        Assert.NotSame(probe, sideOutput);
    }

    private sealed class EmptyOperator : AbstractStreamOperator<int>;

    private sealed class SideOutputTypeInformationTestFunction(OutputTag<int[]> outputTag)
        : ProcessFunction<int[], int>
    {
        public override void ProcessElement(int[] value, Context ctx, ICollector<int> output) =>
            ctx.Output(outputTag, value);
    }
}
