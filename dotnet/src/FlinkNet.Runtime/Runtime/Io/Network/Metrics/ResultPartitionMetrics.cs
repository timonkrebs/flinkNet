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
using FlinkNet.Metrics;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Metrics;

namespace FlinkNet.Runtime.Io.Network.Metrics;

/// <summary>Collects metrics of a result partition. All values are collected in a best-effort way.</summary>
public static class ResultPartitionMetrics
{
    public static void RegisterQueueLengthMetrics(
        IMetricGroup parent, IReadOnlyList<ResultPartition> partitions)
    {
        for (int i = 0; i < partitions.Count; i++)
        {
            ResultPartition partition = partitions[i];
            IMetricGroup group = parent.AddGroup(i.ToString(CultureInfo.InvariantCulture));
            group.Gauge("totalQueueLen", new FuncGauge<long>(() => partition.GetNumberOfQueuedBuffers()));
            group.Gauge("minQueueLen", new FuncGauge<int>(() => GetQueueLengths(partition).Min()));
            group.Gauge("maxQueueLen", new FuncGauge<int>(() => GetQueueLengths(partition).Max()));
            group.Gauge(
                "avgQueueLen",
                new FuncGauge<float>(
                    () => partition.GetNumberOfQueuedBuffers() / (float)partition.NumberOfSubpartitions));
        }
    }

    /// <summary>The number of queued buffers of each subpartition.</summary>
    private static IEnumerable<int> GetQueueLengths(ResultPartition partition) =>
        Enumerable.Range(0, partition.NumberOfSubpartitions).Select(partition.GetNumberOfQueuedBuffers);
}
