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

using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Runtime.Throughput;

namespace FlinkNet.Tests.Runtime.Io.Network;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Builder for the <see cref="NettyShuffleEnvironment"/>.</summary>
public sealed class NettyShuffleEnvironmentBuilder
{
    public ResourceID TaskManagerLocation { get; init; } = ResourceID.Generate();

    public int BufferSize { get; init; } = 32 << 10;

    public int StartingBufferSize { get; init; } = int.MaxValue;

    public int NumNetworkBuffers { get; init; } = 1024;

    public int PartitionRequestInitialBackoff { get; init; }

    public int PartitionRequestMaxBackoff { get; init; }

    public int NetworkBuffersPerChannel { get; init; } = 2;

    public int FloatingNetworkBuffersPerGate { get; init; } = 8;

    public int? MaxRequiredBuffersPerGate { get; init; } = int.MaxValue;

    public int MaxBuffersPerChannel { get; init; } = int.MaxValue;

    public int MaxOverdraftBuffersPerGate { get; init; }

    public bool IsNetworkDetailedMetrics { get; init; }

    public BufferDebloatConfiguration DebloatConfiguration { get; init; } =
        BufferDebloatConfiguration.FromConfiguration(new Configuration());

    public ITaskEventPublisher TaskEventPublisher { get; init; } = new TaskEventDispatcher();

    public ResultPartitionManager ResultPartitionManager { get; init; } = new();

    public IMetricGroup MetricGroup { get; init; } = new UnregisteredMetricsGroup();

    public TaskScheduler IoExecutor { get; init; } = TaskScheduler.Default;

    public NettyShuffleEnvironment Build() =>
        NettyShuffleServiceFactory.CreateNettyShuffleEnvironment(
            BuildConfiguration(),
            TaskManagerLocation,
            TaskEventPublisher,
            ResultPartitionManager,
            MetricGroup,
            IoExecutor);

    public NettyShuffleEnvironmentConfiguration BuildConfiguration() =>
        new()
        {
            NumNetworkBuffers = NumNetworkBuffers,
            NetworkBufferSize = BufferSize,
            StartingBufferSize = StartingBufferSize,
            PartitionRequestInitialBackoff = PartitionRequestInitialBackoff,
            PartitionRequestMaxBackoff = PartitionRequestMaxBackoff,
            NetworkBuffersPerChannel = NetworkBuffersPerChannel,
            FloatingNetworkBuffersPerGate = FloatingNetworkBuffersPerGate,
            MaxRequiredBuffersPerGate = MaxRequiredBuffersPerGate,
            RequestSegmentsTimeout = TimeSpan.FromSeconds(30),
            IsNetworkDetailedMetrics = IsNetworkDetailedMetrics,
            MaxBuffersPerChannel = MaxBuffersPerChannel,
            DebloatConfiguration = DebloatConfiguration,
            MaxOverdraftBuffersPerGate = MaxOverdraftBuffersPerGate,
        };
}
