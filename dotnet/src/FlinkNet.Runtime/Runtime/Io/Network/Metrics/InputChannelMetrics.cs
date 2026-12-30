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
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Metrics;

namespace FlinkNet.Runtime.Io.Network.Metrics;

/// <summary>Collects metrics for <see cref="LocalInputChannel"/>, and for channels to other
/// machines.</summary>
public class InputChannelMetrics(params IMetricGroup[] parents)
{
    public ICounter NumBytesInLocalCounter { get; } =
        CreateCounter(MetricNames.IoNumBytesIn + "Local", parents);

    public ICounter NumBytesInRemoteCounter { get; } =
        CreateCounter(MetricNames.IoNumBytesIn + "Remote", parents);

    public ICounter NumBuffersInLocalCounter { get; } =
        CreateCounter(MetricNames.IoNumBuffersIn + "Local", parents);

    public ICounter NumBuffersInRemoteCounter { get; } =
        CreateCounter(MetricNames.IoNumBuffersIn + "Remote", parents);

    private static MultiCounterWrapper CreateCounter(string name, IMetricGroup[] parents)
    {
        var counters = new ICounter[parents.Length];
        for (int i = 0; i < parents.Length; i++)
        {
            counters[i] = parents[i].Counter(name);
            parents[i].Meter(name + MetricNames.SuffixRate, new MeterView(counters[i]));
        }
        return new MultiCounterWrapper(counters);
    }

    private sealed class MultiCounterWrapper : ICounter
    {
        private readonly ICounter[] _counters;

        public MultiCounterWrapper(ICounter[] counters)
        {
            if (counters.Length == 0)
            {
                throw new ArgumentException("There has to be at least one counter.");
            }
            _counters = counters;
        }

        // assume that the counters are not accessed directly elsewhere
        public long Count => _counters[0].Count;

        public void Inc()
        {
            foreach (ICounter counter in _counters)
            {
                counter.Inc();
            }
        }

        public void Inc(long n)
        {
            foreach (ICounter counter in _counters)
            {
                counter.Inc(n);
            }
        }

        public void Dec()
        {
            foreach (ICounter counter in _counters)
            {
                counter.Dec();
            }
        }

        public void Dec(long n)
        {
            foreach (ICounter counter in _counters)
            {
                counter.Dec(n);
            }
        }
    }
}
