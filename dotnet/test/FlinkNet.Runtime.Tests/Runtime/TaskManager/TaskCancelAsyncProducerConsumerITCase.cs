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

using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Tests.Runtime.Deployment;
using FlinkNet.Tests.Runtime.Io.Network;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.TaskManager;

/// <summary>
/// Tasks that produce and consume their data in threads of their own.
///
/// <para>PORT NOTE: Java's test runs a job in a cluster.</para>
/// </summary>
public class TaskCancelAsyncProducerConsumerITCase
{
    /// <summary>Tests that a task waiting on an async producer/consumer that is stuck in a blocking buffer
    /// request can be properly cancelled. They are stuck since the consumer doesn't give any buffer
    /// back.</summary>
    [Fact]
    public void TestCancelAsyncProducerAndConsumer()
    {
        using var exchange = new LocalExchange(numberOfBuffers: 100, bufferSize: 4096);
        List<IBuffer> buffers = [];
        TestThread? asyncProducer = null;
        TestThread? asyncConsumer = null;
        var producerStarted = new InvokableBehavior
        {
            OnInvoke = invokable =>
            {
                IResultPartitionWriter writer = Assert.Single(invokable.Environment.AllWriters);
                asyncProducer = TestThread.Start(() =>
                {
                    RecordWriter<LongValue> recordWriter =
                        new RecordWriterBuilder<LongValue>().Build(writer);
                    var current = new LongValue(0);
                    while (true)
                    {
                        current.SetValue(current.GetValue() + 1);
                        recordWriter.Emit(current);
                        recordWriter.FlushAll();
                    }
                });
                WaitForEnd(asyncProducer, invokable);
            },
        };
        var consumerStarted = new InvokableBehavior
        {
            OnInvoke = invokable =>
            {
                IndexedInputGate gate = Assert.Single(invokable.Environment.AllInputGates);
                asyncConsumer = TestThread.Start(() =>
                {
                    LocalExchange.RequestPartitions(gate);
                    while (gate.GetNext() is { } next)
                    {
                        buffers.Add(next.Buffer!);
                    }
                });
                WaitForEnd(asyncConsumer, invokable);
            },
        };
        var partitionId = new ResultPartitionID();
        RuntimeTask producer = new TestTaskBuilder(exchange.Environment)
        {
            ResultPartitions =
                [DeploymentTestUtils.CreatePartitionDescriptor(exchange.Location, partitionId: partitionId)],
            Behavior = producerStarted,
        }.Build();
        RuntimeTask consumer = new TestTaskBuilder(exchange.Environment)
        {
            InputGates =
            [
                DeploymentTestUtils.CreateGateDescriptor(
                    exchange.Location, new IndexRange(0, 0), [partitionId]),
            ],
            Behavior = consumerStarted,
        }.Build();
        producer.StartTaskThread();
        consumer.StartTaskThread();
        producerStarted.WaitUntilReached();
        consumerStarted.WaitUntilReached();
        asyncProducer!.WaitUntilBlocked();
        asyncConsumer!.WaitUntilBlocked();

        producer.CancelExecution();
        consumer.CancelExecution();
        producer.WaitForEnd();
        consumer.WaitForEnd();

        Assert.Equal(ExecutionState.Canceled, producer.ExecutionState);
        Assert.Equal(ExecutionState.Canceled, consumer.ExecutionState);
        // Verify the expected Exceptions
        Assert.Throws<CancelTaskException>(asyncProducer.Sync);
        Assert.Throws<InvalidOperationException>(asyncConsumer.Sync);
        Assert.NotEmpty(buffers);
        buffers.ForEach(buffer => buffer.RecycleBuffer());
        exchange.AssertAllBuffersGivenBack();
    }

    /// <summary>Waits for another thread. This is executed in the main task thread and will be interrupted on
    /// cancellation.</summary>
    private static void WaitForEnd(TestThread thread, TestInvokable invokable)
    {
        InvokableBehavior.Get(invokable.Environment.ExecutionId).Reach();
        while (thread.IsAlive)
        {
            try
            {
                Thread.Sleep(1);
            }
            catch (ThreadInterruptedException)
            {
                // wait until the thread has ended by itself
            }
        }
    }
}
