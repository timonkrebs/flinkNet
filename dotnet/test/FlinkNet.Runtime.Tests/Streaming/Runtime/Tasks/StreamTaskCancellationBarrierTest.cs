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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Operators.Co;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>Test checkpoint cancellation barrier.</summary>
public class StreamTaskCancellationBarrierTest
{
    /// <summary>
    /// This test verifies (for one input tasks) that the Stream tasks react the following way to receiving a
    /// checkpoint cancellation barrier: - send a "decline checkpoint" notification out (to the JobManager) -
    /// emit a cancellation barrier downstream.
    /// </summary>
    [Fact]
    public Task TestDeclineCallOnCancelBarrierOneInput()
    {
        var chain = new TestChain();
        chain.Main(new StreamMap<string, string>(new IdentityMap()), StringSerializer.Instance).Send();

        return TestDeclineCallOnCancelBarrier(
            new StreamTaskTestHarnessBuilder(chain) { CollectNetworkEvents = true }
                .AddInput(StringSerializer.Instance, numChannels: 2)
                .Run(environment => new OneInputStreamTask<string, string>(environment)),
            (0, 1),
            (0, 0));
    }

    /// <summary>
    /// This test verifies (for two input tasks) that the Stream tasks react the following way to receiving a
    /// checkpoint cancellation barrier: - send a "decline checkpoint" notification out (to the JobManager) -
    /// emit a cancellation barrier downstream.
    /// </summary>
    [Fact]
    public Task TestDeclineCallOnCancelBarrierTwoInputs()
    {
        var chain = new TestChain();
        chain.Main<string>(
                SimpleOperatorFactory.Of(new CoStreamMap<string, string, string>(new UnionCoMap())),
                StringSerializer.Instance,
                StringSerializer.Instance,
                StringSerializer.Instance)
            .Send();

        return TestDeclineCallOnCancelBarrier(
            new StreamTaskTestHarnessBuilder(chain) { CollectNetworkEvents = true }
                .AddInput(StringSerializer.Instance)
                .AddInput(StringSerializer.Instance)
                .Run(environment => new TwoInputStreamTask<string, string, string>(environment)),
            (0, 0),
            (1, 0));
    }

    /// <param name="task">The task, which runs already.</param>
    /// <param name="channels">All channels of the task, each as the number of the input and the number of the
    /// channel.</param>
    private static async Task TestDeclineCallOnCancelBarrier<TTask>(
        RunningTask<TTask> task, params (int Gate, int Channel)[] channels)
        where TTask : StreamTask
    {
        task.WaitUntilRunning();

        // emit cancellation barriers
        foreach ((int gate, int channel) in channels)
        {
            task.InputGates[gate].SendEvent(new CancelCheckpointMarker(2L), channel);
        }

        task.WaitForInputProcessing();

        // the decline call should go to the coordinator
        (long checkpointId, CheckpointException cause) = Assert.Single(task.Environment.DeclinedCheckpoints);
        Assert.Equal(2L, checkpointId);
        Assert.Equal(
            CheckpointFailureReason.CheckpointDeclinedOnCancellationBarrier, cause.CheckpointFailureReason);

        // a cancellation barrier should be downstream
        Assert.Equal([new CancelCheckpointMarker(2L)], task.Output);

        // cancel and shutdown
        task.EndInput();
        await task.Completion.OrTimeout();
    }

    private sealed class IdentityMap : IMapFunction<string, string>
    {
        public string Map(string value) => value;
    }

    private sealed class UnionCoMap : ICoMapFunction<string, string, string>
    {
        public string Map1(string value) => value;

        public string Map2(string value) => value;
    }
}
