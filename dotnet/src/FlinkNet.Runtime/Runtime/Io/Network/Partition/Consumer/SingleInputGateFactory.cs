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

using System.Globalization;
using FlinkNet.Annotations;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Throughput;
using FlinkNet.Util.Clocks;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>
/// Factory for <see cref="SingleInputGate"/>.
///
/// <para>PORT NOTE: Java reads the settings from a <c>NettyShuffleEnvironmentConfiguration</c>, and the
/// partitions to consume from an <c>InputGateDeploymentDescriptor</c>. Both follow with the deployment of
/// tasks, together with partitions on other machines.</para>
/// </summary>
public class SingleInputGateFactory(
    ResultPartitionManager partitionManager,
    ITaskEventPublisher taskEventPublisher,
    NetworkBufferPool networkBufferPool,
    int partitionRequestInitialBackoff,
    int partitionRequestMaxBackoff,
    int? maxRequiredBuffersPerGate,
    int configuredNetworkBuffersPerChannel,
    int floatingNetworkBuffersPerGate,
    BufferDebloatConfiguration debloatConfiguration)
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(SingleInputGateFactory));

    /// <summary>Creates an input gate and all of its input channels.</summary>
    /// <param name="owningTaskName">the name of the task that reads from the gate</param>
    /// <param name="networkInputGroup">the group for the metrics of the gate</param>
    /// <param name="gateIndex">the index of the gate within the task</param>
    /// <param name="consumedResultId">the ID of the consumed intermediate result</param>
    /// <param name="consumedPartitionType">the type of the consumed partitions</param>
    /// <param name="consumedPartitions">the partitions to consume, and which subpartitions of them. There is
    /// one input channel for each of them.</param>
    /// <param name="metrics">the metrics of the channels</param>
    public SingleInputGate Create(
        string owningTaskName,
        IMetricGroup networkInputGroup,
        int gateIndex,
        IntermediateDataSetID consumedResultId,
        ResultPartitionType consumedPartitionType,
        IReadOnlyList<(ResultPartitionID PartitionId, ResultSubpartitionIndexSet Subpartitions)>
            consumedPartitions,
        InputChannelMetrics metrics)
    {
        GateBuffersSpec gateBuffersSpec = InputGateSpecUtils.CreateGateBuffersSpec(
            maxRequiredBuffersPerGate,
            configuredNetworkBuffersPerChannel,
            floatingNetworkBuffersPerGate,
            consumedPartitionType,
            consumedPartitions.Count,
            enableTieredStorage: false);

        var inputGate = new SingleInputGate(
            owningTaskName,
            gateIndex,
            consumedResultId,
            consumedPartitionType,
            consumedPartitions.Count,
            CreateBufferPoolFactory(
                networkBufferPool,
                gateBuffersSpec.RequiredFloatingBuffers,
                gateBuffersSpec.TotalFloatingBuffers),
            networkBufferPool,
            new ThroughputCalculator(SystemClock.Instance),
            MaybeCreateBufferDebloater(owningTaskName, gateIndex, networkInputGroup));

        inputGate.SetInputChannels([.. consumedPartitions.Select((partition, index) =>
            new LocalRecoveredInputChannel(
                inputGate,
                index,
                partition.PartitionId,
                partition.Subpartitions,
                partitionManager,
                taskEventPublisher,
                partitionRequestInitialBackoff,
                partitionRequestMaxBackoff,
                gateBuffersSpec.EffectiveExclusiveBuffersPerChannel,
                metrics))]);

        Log.LogDebug(
            "{TaskName}: Created {NumberOfChannels} input channels.",
            owningTaskName,
            consumedPartitions.Count);
        return inputGate;
    }

    private BufferDebloater? MaybeCreateBufferDebloater(
        string owningTaskName, int gateIndex, IMetricGroup networkInputGroup)
    {
        IMetricGroup inputGroup = networkInputGroup.AddGroup(
            gateIndex.ToString(CultureInfo.InvariantCulture));
        if (!debloatConfiguration.IsEnabled)
        {
            return null;
        }

        var bufferDebloater = new BufferDebloater(
            owningTaskName,
            gateIndex,
            (long)debloatConfiguration.TargetTotalTime.TotalMilliseconds,
            debloatConfiguration.StartingBufferSize,
            debloatConfiguration.MaxBufferSize,
            debloatConfiguration.MinBufferSize,
            debloatConfiguration.BufferDebloatThresholdPercentages,
            debloatConfiguration.NumberOfSamples);
        inputGroup.Gauge(
            MetricNames.EstimatedTimeToConsumeBuffers,
            new FuncGauge<long>(
                () => (long)bufferDebloater.LastEstimatedTimeToConsumeBuffers.TotalMilliseconds));
        inputGroup.Gauge(
            MetricNames.DebloatedBufferSize, new FuncGauge<int>(() => bufferDebloater.LastBufferSize));
        return bufferDebloater;
    }

    [VisibleForTesting]
    internal static Func<IBufferPool> CreateBufferPoolFactory(
        IBufferPoolFactory bufferPoolFactory, int minFloatingBuffersPerGate, int maxFloatingBuffersPerGate) =>
        () => bufferPoolFactory.CreateBufferPool(minFloatingBuffersPerGate, maxFloatingBuffersPerGate);
}
