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

using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;

namespace FlinkNet.Tests.Runtime.Io.Network.Util;

/// <summary>A test subpartition view consumer.</summary>
/// <param name="isSlowConsumer">Flag indicating whether the consumer is slow. If true, the consumer will
/// sleep a random number of milliseconds between returned buffers.</param>
/// <param name="onBuffer">The callback to handle a read buffer.</param>
public sealed class TestSubpartitionConsumer(bool isSlowConsumer, Action<IBuffer> onBuffer)
    : IBufferAvailabilityListener
{
    private readonly Random _random = new(2);

    private readonly SemaphoreSlim _dataAvailable = new(0);

    public void Run(IResultSubpartitionView subpartitionView)
    {
        try
        {
            while (true)
            {
                _dataAvailable.Wait();

                bool isDataAvailable = true;
                while (isDataAvailable && subpartitionView.GetNextBuffer() is { } bufferAndBacklog)
                {
                    if (isSlowConsumer)
                    {
                        Thread.Sleep(_random.Next(TestSubpartitionProducer.MaxSleepTimeMs + 1));
                    }

                    isDataAvailable = bufferAndBacklog.IsDataAvailable;
                    if (bufferAndBacklog.Buffer.IsBuffer)
                    {
                        onBuffer(bufferAndBacklog.Buffer);
                        continue;
                    }

                    AbstractEvent @event = EventSerializer.FromBuffer(bufferAndBacklog.Buffer);
                    bufferAndBacklog.Buffer.RecycleBuffer();
                    if (@event is EndOfPartitionEvent)
                    {
                        return;
                    }
                }
            }
        }
        finally
        {
            subpartitionView.ReleaseAllResources();
        }
    }

    public void NotifyDataAvailable(IResultSubpartitionView view) => _dataAvailable.Release();
}
