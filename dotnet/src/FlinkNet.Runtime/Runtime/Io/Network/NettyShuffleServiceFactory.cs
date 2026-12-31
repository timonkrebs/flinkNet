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

using FlinkNet.Annotations;
using FlinkNet.Metrics;
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.TaskManager;

namespace FlinkNet.Runtime.Io.Network;

/// <summary>
/// Creates the <see cref="NettyShuffleEnvironment"/> of a TaskManager.
///
/// <para>PORT NOTE: the interface <c>ShuffleServiceFactory</c>, with which another implementation can be
/// plugged in, follows with the TaskManager.</para>
/// </summary>
public static class NettyShuffleServiceFactory
{
    /// <param name="config">the settings of the environment</param>
    /// <param name="taskExecutorResourceId">the id of the TaskManager</param>
    /// <param name="taskEventPublisher">passes on the events that a consumer sends to the producer of its
    /// records</param>
    /// <param name="metricGroup">the group for the metrics of the environment</param>
    /// <param name="ioExecutor">runs potentially slow work, such as releasing partitions</param>
    public static NettyShuffleEnvironment CreateNettyShuffleEnvironment(
        NettyShuffleEnvironmentConfiguration config,
        ResourceID taskExecutorResourceId,
        ITaskEventPublisher taskEventPublisher,
        IMetricGroup metricGroup,
        TaskScheduler ioExecutor) =>
        CreateNettyShuffleEnvironment(
            config,
            taskExecutorResourceId,
            taskEventPublisher,
            new ResultPartitionManager(),
            metricGroup,
            ioExecutor);

    [VisibleForTesting]
    internal static NettyShuffleEnvironment CreateNettyShuffleEnvironment(
        NettyShuffleEnvironmentConfiguration config,
        ResourceID taskExecutorResourceId,
        ITaskEventPublisher taskEventPublisher,
        ResultPartitionManager resultPartitionManager,
        IMetricGroup metricGroup,
        TaskScheduler ioExecutor)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(taskExecutorResourceId);
        ArgumentNullException.ThrowIfNull(taskEventPublisher);
        ArgumentNullException.ThrowIfNull(metricGroup);
        ArgumentNullException.ThrowIfNull(ioExecutor);

        var networkBufferPool = new NetworkBufferPool(
            config.NumNetworkBuffers, config.NetworkBufferSize, config.RequestSegmentsTimeout);
        NettyShuffleMetricFactory.RegisterShuffleMetrics(metricGroup, networkBufferPool);

        var resultPartitionFactory = new ResultPartitionFactory(
            resultPartitionManager,
            networkBufferPool,
            config.NetworkBuffersPerChannel,
            config.FloatingNetworkBuffersPerGate,
            config.StartingBufferSize,
            config.MaxBuffersPerChannel,
            config.MaxOverdraftBuffersPerGate);

        var singleInputGateFactory = new SingleInputGateFactory(
            taskExecutorResourceId, config, resultPartitionManager, taskEventPublisher, networkBufferPool);

        return new NettyShuffleEnvironment(
            config,
            networkBufferPool,
            resultPartitionManager,
            resultPartitionFactory,
            singleInputGateFactory,
            ioExecutor);
    }
}
