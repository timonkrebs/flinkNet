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

using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using StringTask = OneInputStreamTask<string, string>;

/// <summary>Tests for the <see cref="StreamTask"/> cancellation. Those that need a TaskManager's <c>Task</c> are
/// in <see cref="StreamTaskITCase"/>.</summary>
public class StreamTaskCancellationTest
{
    [Fact]
    public void TestDoNotInterruptWhileClosing()
    {
        var wasInterrupted = new SharedReference<List<bool>>([]);
        var chain = new TestChain();
        chain.Main(new TestInterruptInCloseOperator(wasInterrupted), StringSerializer.Instance).Send();

        // PORT NOTE: Java's test cancels the task, and with it, the operator doesn't notice a failed
        // assertion. The interruption is off after a normal end and after a cancellation.
        using (StreamTaskMailboxTestHarness<StringTask> harness = Build(chain))
        {
            harness.WaitForTaskCompletion();
            harness.FinishProcessing();
        }

        using (Build(chain))
        {
        }

        Assert.Equal([false, false], wasInterrupted.Value);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestCancelTaskShouldPreventAdditionalTimersFromBeingFired(bool processingTime)
    {
        const int NumKeyedTimersToRegister = 100;
        const int NumKeyedTimersToFire = 10;
        int numKeyedTimersFired = 0;
        var onTimer = new SharedReference<Action[]>([() => { }]);
        var chain = new TestChain();
        chain.Main(
                new TaskWithPreRegisteredTimers(NumKeyedTimersToRegister, processingTime, onTimer),
                StringSerializer.Instance)
            .With(config => config.SetStateKeySerializer(StringSerializer.Instance))
            .Send();
        using StreamTaskMailboxTestHarness<StringTask> harness = Build(chain);
        onTimer.Value[0] = () =>
        {
            if (++numKeyedTimersFired >= NumKeyedTimersToFire)
            {
                harness.Task.Cancel();
            }
        };

        harness.ProcessElement(Watermark.MaxWatermark);
        // We need to wait for the first timer being fired, otherwise this is prone to race condition because
        // processing time timers are put into mailbox from a different thread.
        harness.ProcessUntil(() => numKeyedTimersFired > 0);

        Assert.Equal(NumKeyedTimersToFire, numKeyedTimersFired);
    }

    private static StreamTaskMailboxTestHarness<StringTask> Build(TestChain chain) =>
        new StreamTaskTestHarnessBuilder(chain)
            .AddInput(StringSerializer.Instance)
            .Build(environment => new StringTask(environment));

    /// <summary>Records whether the thread of the task can be interrupted while the operator is
    /// closed.</summary>
    private sealed class TestInterruptInCloseOperator(SharedReference<List<bool>> wasInterrupted)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public override void Close()
        {
            base.Close();

            var mayEnd = new ManualResetEventSlim();
            bool isInterrupted = false;
            var thread = new Thread(() =>
            {
                try
                {
                    mayEnd.Wait();
                    Thread.Sleep(0);
                }
                catch (ThreadInterruptedException)
                {
                    isInterrupted = true;
                }
            });
            thread.Start();
            ContainingTask!.MaybeInterruptOnCancel(thread, null, null);
            mayEnd.Set();
            thread.Join();
            wasInterrupted.Value.Add(isInterrupted);
        }

        public void ProcessElement(StreamRecord<string> element)
        {
        }
    }

    private sealed class TaskWithPreRegisteredTimers(
        int numTimersToRegister, bool processingTime, SharedReference<Action[]> onTimer)
        : AbstractStreamOperator<string>,
            IOneInputStreamOperator<string, string>,
            ITriggerable<string, VoidNamespace>
    {
        public override void Open()
        {
            IInternalTimerService<VoidNamespace> timerService =
                GetInternalTimerService("test-timers", VoidNamespaceSerializer.Instance, this);
            for (int i = 0; i < numTimersToRegister; i++)
            {
                SetCurrentKey($"key-{i}");
                if (processingTime)
                {
                    timerService.RegisterProcessingTimeTimer(VoidNamespace.Instance, 0);
                }
                else
                {
                    timerService.RegisterEventTimeTimer(VoidNamespace.Instance, 0);
                }
            }
        }

        public void ProcessElement(StreamRecord<string> element)
        {
        }

        public void OnEventTime(IInternalTimer<string, VoidNamespace> timer)
        {
            Assert.False(processingTime);
            onTimer.Value[0]();
        }

        public void OnProcessingTime(IInternalTimer<string, VoidNamespace> timer)
        {
            Assert.True(processingTime);
            onTimer.Value[0]();
        }
    }
}
