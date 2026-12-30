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

using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;

namespace FlinkNet.Tests.Runtime.Io.Network.Util;

/// <summary>A test subpartition producer.</summary>
/// <param name="subpartition">The <see cref="ResultSubpartition"/> to add data to.</param>
/// <param name="isSlowProducer">Flag indicating whether the producer is slow. If true, the producer will
/// sleep a random number of milliseconds between adding buffers.</param>
/// <param name="buffers">The data of the buffers to add.</param>
public sealed class TestSubpartitionProducer(
    ResultSubpartition subpartition, bool isSlowProducer, IEnumerable<byte[]> buffers)
{
    /// <summary>The maximum number of milliseconds that a slow producer or consumer sleeps.</summary>
    public const int MaxSleepTimeMs = 2;

    private readonly Random _random = new(1);

    public void Run()
    {
        bool success = false;
        try
        {
            foreach (byte[] buffer in buffers)
            {
                MemorySegment segment = MemorySegmentFactory.Wrap(buffer);
                subpartition.Add(
                    new BufferConsumer(
                        new NetworkBuffer(segment, FreeingBufferRecycler.Instance, BufferDataType.DataBuffer),
                        segment.Size));

                if (isSlowProducer)
                {
                    Thread.Sleep(_random.Next(MaxSleepTimeMs + 1));
                }
            }
            subpartition.Finish();
            success = true;
        }
        finally
        {
            if (!success)
            {
                subpartition.Release();
            }
        }
    }
}
