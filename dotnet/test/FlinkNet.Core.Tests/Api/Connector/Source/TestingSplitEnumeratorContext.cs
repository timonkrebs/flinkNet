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

using FlinkNet.Api.Connector.Source;
using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;

namespace FlinkNet.Tests.Api.Connector.Source;

/// <summary>An enumerator context that records the messages to the readers.</summary>
internal sealed class TestingSplitEnumeratorContext<TSplit>(int parallelism) : ISplitEnumeratorContext<TSplit>
    where TSplit : ISourceSplit
{
    private readonly MetricGroup _metricGroup = new();

    /// <summary>The splits that each subtask has got.</summary>
    public Dictionary<int, List<TSplit>> AssignedSplits { get; } = [];

    /// <summary>The subtasks that will not get any more splits.</summary>
    public List<int> SubtasksWithoutMoreSplits { get; } = [];

    public long NumUnassignedSplits => _metricGroup.UnassignedSplitsGauge!.GetValue();

    public int CurrentParallelism => parallelism;

    public ISplitEnumeratorMetricGroup GetMetricGroup() => _metricGroup;

    public IReadOnlyDictionary<int, ReaderInfo> RegisteredReaders() => new Dictionary<int, ReaderInfo>();

    public void SendEventToSourceReader(int subtaskId, ISourceEvent sourceEvent) =>
        throw new NotSupportedException();

    public void AssignSplits(SplitsAssignment<TSplit> newSplitAssignments)
    {
        foreach ((int subtask, IList<TSplit> splits) in newSplitAssignments.Assignment)
        {
            if (!AssignedSplits.TryGetValue(subtask, out List<TSplit>? assigned))
            {
                AssignedSplits[subtask] = assigned = [];
            }
            assigned.AddRange(splits);
        }
    }

    public void SignalNoMoreSplits(int subtask) => SubtasksWithoutMoreSplits.Add(subtask);

    public void CallAsync<T>(Func<T> callable, Action<T?, Exception?> handler) =>
        throw new NotSupportedException();

    public void CallAsync<T>(
        Func<T> callable, Action<T?, Exception?> handler, long initialDelayMillis, long periodMillis) =>
        throw new NotSupportedException();

    public void RunInCoordinatorThread(Action runnable) => throw new NotSupportedException();

    private sealed class MetricGroup : UnregisteredMetricsGroup, ISplitEnumeratorMetricGroup
    {
        public IGauge<long>? UnassignedSplitsGauge { get; private set; }

        public TGauge SetUnassignedSplitsGauge<TGauge>(TGauge unassignedSplitsGauge)
            where TGauge : IGauge<long>
        {
            UnassignedSplitsGauge = unassignedSplitsGauge;
            return unassignedSplitsGauge;
        }
    }
}
