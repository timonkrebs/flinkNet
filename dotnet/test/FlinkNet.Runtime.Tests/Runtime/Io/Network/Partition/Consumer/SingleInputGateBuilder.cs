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
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Throughput;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>Utility class to encapsulate the logic of building a <see cref="SingleInputGate"/>
/// instance.</summary>
public sealed class SingleInputGateBuilder
{
    public ResultPartitionType PartitionType { get; init; } = ResultPartitionType.Pipelined;

    public int GateIndex { get; init; }

    public int NumberOfChannels { get; init; } = 1;

    public IMemorySegmentProvider SegmentProvider { get; init; } = new StubMemorySegmentProvider();

    public Func<IBufferPool> BufferPoolFactory { get; init; } = () => new NoOpBufferPool();

    public Clock Clock { get; init; } = SystemClock.Instance;

    /// <summary>Measures how much data the gate gets. By default, it uses the <see cref="Clock"/>.</summary>
    public ThroughputCalculator? ThroughputCalculator { get; init; }

    public BufferDebloater? BufferDebloater { get; init; }

    public bool IsCheckpointingDuringRecoveryEnabled { get; init; }

    public SingleInputGate Build() =>
        new(
            "Single Input Gate",
            GateIndex,
            new IntermediateDataSetID(),
            PartitionType,
            NumberOfChannels,
            BufferPoolFactory,
            SegmentProvider,
            ThroughputCalculator ?? new ThroughputCalculator(Clock),
            BufferDebloater)
        {
            IsCheckpointingDuringRecoveryEnabled = IsCheckpointingDuringRecoveryEnabled,
        };

    /// <summary>A provider that has no segments.</summary>
    private sealed class StubMemorySegmentProvider : IMemorySegmentProvider
    {
        public IReadOnlyCollection<MemorySegment> RequestUnpooledMemorySegments(
            int numberOfSegmentsToRequest) => [];

        public void RecycleUnpooledMemorySegments(IReadOnlyCollection<MemorySegment> segments)
        {
        }
    }
}
