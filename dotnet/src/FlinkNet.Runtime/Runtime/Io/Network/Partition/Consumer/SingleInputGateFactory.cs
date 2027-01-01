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
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Deployment;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Metrics;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Runtime.Throughput;
using FlinkNet.Util.Clocks;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>
/// Factory for <see cref="SingleInputGate"/>.
///
/// <para>PORT NOTE: only partitions of the same TaskManager can be consumed so far. Channels to other
/// machines follow with the connections between them.</para>
/// </summary>
public class SingleInputGateFactory(
    ResourceID taskExecutorResourceId,
    NettyShuffleEnvironmentConfiguration networkConfig,
    ResultPartitionManager partitionManager,
    ITaskEventPublisher taskEventPublisher,
    NetworkBufferPool networkBufferPool)
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(SingleInputGateFactory));

    /// <summary>Creates an input gate and all of its input channels.</summary>
    /// <param name="owner">the task that reads from the gate</param>
    /// <param name="gateIndex">the index of the gate within the task</param>
    /// <param name="igdd">describes the partitions to consume</param>
    /// <param name="metrics">the metrics of the channels</param>
    public SingleInputGate Create(
        ShuffleIOOwnerContext owner,
        int gateIndex,
        InputGateDeploymentDescriptor igdd,
        InputChannelMetrics metrics)
    {
        int numberOfInputChannels = igdd.ShuffleDescriptors.Count;
        GateBuffersSpec gateBuffersSpec = InputGateSpecUtils.CreateGateBuffersSpec(
            networkConfig.MaxRequiredBuffersPerGate,
            networkConfig.NetworkBuffersPerChannel,
            networkConfig.FloatingNetworkBuffersPerGate,
            igdd.ConsumedPartitionType,
            numberOfInputChannels,
            enableTieredStorage: false);

        var inputGate = new SingleInputGate(
            owner.OwnerName,
            gateIndex,
            igdd.ConsumedResultId,
            igdd.ConsumedPartitionType,
            numberOfInputChannels,
            CreateBufferPoolFactory(
                networkBufferPool,
                gateBuffersSpec.RequiredFloatingBuffers,
                gateBuffersSpec.TotalFloatingBuffers),
            networkBufferPool,
            new ThroughputCalculator(SystemClock.Instance),
            MaybeCreateBufferDebloater(owner.OwnerName, gateIndex, owner.InputGroup));

        var subpartitions = new ResultSubpartitionIndexSet(igdd.ConsumedSubpartitionIndexRange);
        inputGate.SetInputChannels([.. igdd.ShuffleDescriptors.Select((shuffleDescriptor, index) =>
            CreateInputChannel(
                inputGate,
                index,
                gateBuffersSpec.EffectiveExclusiveBuffersPerChannel,
                shuffleDescriptor,
                subpartitions,
                metrics))]);

        Log.LogDebug(
            "{TaskName}: Created {NumberOfChannels} input channels.", owner.OwnerName, numberOfInputChannels);
        return inputGate;
    }

    private LocalRecoveredInputChannel CreateInputChannel(
        SingleInputGate inputGate,
        int index,
        int buffersPerChannel,
        IShuffleDescriptor shuffleDescriptor,
        ResultSubpartitionIndexSet subpartitions,
        InputChannelMetrics metrics)
    {
        if (shuffleDescriptor is not NettyShuffleDescriptor nettyShuffleDescriptor)
        {
            throw new ArgumentException(
                $"Unsupported ShuffleDescriptor type <{shuffleDescriptor.GetType()}>, only "
                    + $"<{typeof(NettyShuffleDescriptor)}> is supported");
        }

        if (!nettyShuffleDescriptor.IsLocalTo(taskExecutorResourceId))
        {
            throw new NotSupportedException(
                $"The partition {shuffleDescriptor.ResultPartitionID} belongs to another TaskManager. The "
                    + "exchange of records between machines is not supported yet.");
        }

        return new LocalRecoveredInputChannel(
            inputGate,
            index,
            shuffleDescriptor.ResultPartitionID,
            subpartitions,
            partitionManager,
            taskEventPublisher,
            networkConfig.PartitionRequestInitialBackoff,
            networkConfig.PartitionRequestMaxBackoff,
            buffersPerChannel,
            metrics);
    }

    private BufferDebloater? MaybeCreateBufferDebloater(
        string owningTaskName, int gateIndex, IMetricGroup networkInputGroup)
    {
        BufferDebloatConfiguration debloatConfiguration = networkConfig.DebloatConfiguration;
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
