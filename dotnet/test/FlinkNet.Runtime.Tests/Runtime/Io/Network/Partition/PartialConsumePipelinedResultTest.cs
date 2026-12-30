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

using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Test for consuming a pipelined result only partially.</summary>
public class PartialConsumePipelinedResultTest
{
    /// <summary>
    /// Tests a fix for FLINK-1930.
    ///
    /// <para>When consuming a pipelined result only partially, it is possible that local channels release the
    /// buffer pool, which is associated with the result partition, too early. If the producer is still
    /// producing data when this happens, it runs into an IllegalStateException, because of the destroyed
    /// buffer pool.</para>
    ///
    /// <para>PORT NOTE: Java runs a job with two vertices.</para>
    /// </summary>
    [Fact]
    public void TestPartialConsumePipelinedResultReceiver()
    {
        using var exchange = new LocalExchange(numberOfBuffers: 128, bufferSize: 512);
        ResultPartition partition = exchange.CreatePartition(1, ResultPartitionType.Pipelined);
        SingleInputGate gate = exchange.CreateGate(new ResultSubpartitionIndexSet(0), partition.PartitionId);

        // Sends a fixed number of buffers and sleeps in-between sends.
        TestThread sender = TestThread.Start(() =>
        {
            for (int i = 0; i < 8; i++)
            {
                partition.EmitRecord(new byte[1024], 0);
                Thread.Sleep(10);
            }
            partition.Finish();
            partition.Dispose();
        });

        // Reads a single buffer and recycles it.
        LocalExchange.RequestPartitions(gate);
        gate.GetNext()!.Buffer!.RecycleBuffer();
        gate.Dispose();

        sender.Sync();
        Assert.True(partition.IsReleased);
        exchange.AssertAllBuffersGivenBack();
    }
}
