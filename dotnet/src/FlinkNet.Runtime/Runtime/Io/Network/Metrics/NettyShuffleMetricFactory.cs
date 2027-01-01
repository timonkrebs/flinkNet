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
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Metrics;

namespace FlinkNet.Runtime.Io.Network.Metrics;

/// <summary>
/// Factory for netty shuffle service metrics.
///
/// <para>PORT NOTE: only channels to other machines have buffers of their own and a queue. Until they are
/// ported, the metric of the exclusive buffers is always 0, as for local channels in Java, and the detailed
/// metrics only contain the queues of the partitions.</para>
/// </summary>
public static class NettyShuffleMetricFactory
{
    // shuffle environment level metrics: Shuffle.Netty.*
    private const string MetricTotalMemorySegment = "TotalMemorySegments";
    private const string MetricTotalMemory = "TotalMemory";

    private const string MetricAvailableMemorySegment = "AvailableMemorySegments";
    private const string MetricAvailableMemory = "AvailableMemory";

    private const string MetricUsedMemorySegment = "UsedMemorySegments";
    private const string MetricUsedMemory = "UsedMemory";

    private const string MetricRequestedMemoryUsage = "RequestedMemoryUsage";

    // task level metric group structure: Shuffle.Netty.<Input|Output>.Buffers
    private const string MetricGroupShuffle = "Shuffle";
    private const string MetricGroupNetty = "Netty";
    public const string MetricGroupOutput = "Output";
    public const string MetricGroupInput = "Input";
    private const string MetricGroupBuffers = "Buffers";

    // task level output metrics: Shuffle.Netty.Output.*
    private const string MetricOutputQueueLength = "outputQueueLength";
    private const string MetricOutputQueueSize = "outputQueueSize";
    private const string MetricOutputPoolUsage = "outPoolUsage";

    // task level input metrics: Shuffle.Netty.Input.*
    private const string MetricInputQueueLength = "inputQueueLength";
    private const string MetricInputQueueSize = "inputQueueSize";
    private const string MetricInputPoolUsage = "inPoolUsage";
    private const string MetricInputFloatingBuffersUsage = "inputFloatingBuffersUsage";
    private const string MetricInputExclusiveBuffersUsage = "inputExclusiveBuffersUsage";

    public static void RegisterShuffleMetrics(IMetricGroup metricGroup, NetworkBufferPool networkBufferPool)
    {
        IMetricGroup networkGroup = CreateShuffleIOOwnerMetricGroup(metricGroup);
        networkGroup.Gauge(
            MetricTotalMemorySegment,
            new FuncGauge<int>(() => networkBufferPool.TotalNumberOfMemorySegments));
        networkGroup.Gauge(MetricTotalMemory, new FuncGauge<long>(() => networkBufferPool.TotalMemory));

        networkGroup.Gauge(
            MetricAvailableMemorySegment,
            new FuncGauge<int>(() => networkBufferPool.NumberOfAvailableMemorySegments));
        networkGroup.Gauge(
            MetricAvailableMemory, new FuncGauge<long>(() => networkBufferPool.AvailableMemory));

        networkGroup.Gauge(
            MetricUsedMemorySegment,
            new FuncGauge<int>(() => networkBufferPool.NumberOfUsedMemorySegments));
        networkGroup.Gauge(MetricUsedMemory, new FuncGauge<long>(() => networkBufferPool.UsedMemory));

        networkGroup.Gauge(MetricRequestedMemoryUsage, new RequestedMemoryUsageMetric(networkBufferPool));
    }

    public static IMetricGroup CreateShuffleIOOwnerMetricGroup(IMetricGroup parentGroup) =>
        parentGroup.AddGroup(MetricGroupShuffle).AddGroup(MetricGroupNetty);

    public static void RegisterOutputMetrics(
        bool isDetailedMetrics, IMetricGroup outputGroup, IReadOnlyList<ResultPartition> resultPartitions)
    {
        IMetricGroup buffersGroup = outputGroup.AddGroup(MetricGroupBuffers);
        if (isDetailedMetrics)
        {
            ResultPartitionMetrics.RegisterQueueLengthMetrics(outputGroup, resultPartitions);
        }

        buffersGroup.Gauge(
            MetricOutputQueueLength,
            new FuncGauge<int>(
                () => resultPartitions.Sum(partition => partition.GetNumberOfQueuedBuffers())));
        buffersGroup.Gauge(
            MetricOutputQueueSize,
            new FuncGauge<long>(
                () => resultPartitions.Sum(partition => partition.GetSizeOfQueuedBuffersUnsafe())));
        buffersGroup.Gauge(
            MetricOutputPoolUsage,
            new FuncGauge<float>(
                () => GetUsage(resultPartitions.Select(partition => partition.BufferPoolOrNull))));
    }

    public static void RegisterInputMetrics(
        IMetricGroup inputGroup, IReadOnlyList<SingleInputGate> inputGates)
    {
        IMetricGroup buffersGroup = inputGroup.AddGroup(MetricGroupBuffers);
        buffersGroup.Gauge(
            MetricInputQueueLength,
            new FuncGauge<int>(() => inputGates.Sum(gate => gate.GetNumberOfQueuedBuffers())));
        buffersGroup.Gauge(
            MetricInputQueueSize,
            new FuncGauge<long>(() => inputGates.Sum(gate => gate.GetSizeOfQueuedBuffers())));

        var floatingBuffersUsage =
            new FuncGauge<float>(() => GetUsage(inputGates.Select(gate => gate.BufferPoolOrNull)));
        buffersGroup.Gauge(MetricInputExclusiveBuffersUsage, new FuncGauge<float>(() => 0));
        buffersGroup.Gauge(MetricInputFloatingBuffersUsage, floatingBuffersUsage);
        buffersGroup.Gauge(MetricInputPoolUsage, floatingBuffersUsage);
    }

    /// <summary>Registers the maximal time to consume all buffers of all input gates.</summary>
    public static void RegisterDebloatingTaskMetrics(
        IReadOnlyList<SingleInputGate> inputGates, IMetricGroup taskGroup) =>
        taskGroup.Gauge(
            MetricNames.EstimatedTimeToConsumeBuffers,
            // PORT NOTE: Java returns Long.MIN_VALUE for a task without inputs.
            new FuncGauge<long>(() => inputGates
                .Select(gate => (long)gate.LastEstimatedTimeToConsume.TotalMilliseconds)
                .DefaultIfEmpty()
                .Max()));

    /// <summary>The used part of the buffers of all pools. A pool that isn't created yet has none.</summary>
    private static float GetUsage(IEnumerable<IBufferPool?> bufferPools)
    {
        int usedBuffers = 0;
        int totalBuffers = 0;
        foreach (IBufferPool? bufferPool in bufferPools)
        {
            if (bufferPool is not null)
            {
                usedBuffers += bufferPool.BestEffortGetNumOfUsedBuffers();
                totalBuffers += bufferPool.NumBuffers;
            }
        }

        return totalBuffers != 0 ? (float)usedBuffers / totalBuffers : 0;
    }

    /// <summary>This is a small hack. Instead of spawning a custom thread to monitor
    /// <see cref="NetworkBufferPool"/> usage, we are re-using <see cref="IView.Update"/> method for this
    /// purpose.</summary>
    private sealed class RequestedMemoryUsageMetric(NetworkBufferPool networkBufferPool) : IGauge<int>, IView
    {
        public int GetValue() => networkBufferPool.EstimatedRequestedSegmentsUsage;

        public void Update() => networkBufferPool.MaybeLogUsageWarning();
    }
}
