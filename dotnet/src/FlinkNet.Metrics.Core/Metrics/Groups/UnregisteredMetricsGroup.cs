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

namespace FlinkNet.Metrics.Groups;

/// <summary>
/// A special <see cref="IMetricGroup"/> that does not register any metrics at the metrics
/// registry and any reporters.
///
/// <para>PORT NOTE: the factory methods for the groups of sources, sinks and caches follow with their
/// subsystems.</para>
/// </summary>
[Internal]
public class UnregisteredMetricsGroup : IMetricGroup
{
    public ICounter Counter(string name) => new SimpleCounter();

    public TCounter Counter<TCounter>(string name, TCounter counter)
        where TCounter : ICounter =>
        counter;

    public IGauge<T> Gauge<T>(string name, IGauge<T> gauge) => gauge;

    public TMeter Meter<TMeter>(string name, TMeter meter)
        where TMeter : IMeter =>
        meter;

    public THistogram Histogram<THistogram>(string name, THistogram histogram)
        where THistogram : IHistogram =>
        histogram;

    public IMetricGroup AddGroup(string name) => new UnregisteredMetricsGroup();

    public IMetricGroup AddGroup(string key, string value) => new UnregisteredMetricsGroup();

    public string[] GetScopeComponents() => [];

    public IDictionary<string, string> GetAllVariables() => new Dictionary<string, string>();

    public string GetMetricIdentifier(string metricName) => metricName;

    public string GetMetricIdentifier(string metricName, ICharacterFilter filter) => metricName;

    public static IOperatorMetricGroup CreateOperatorMetricGroup() => new UnregisteredOperatorMetricGroup();

    public static IOperatorIOMetricGroup CreateOperatorIOMetricGroup() =>
        new UnregisteredOperatorIOMetricGroup();

    private sealed class UnregisteredOperatorMetricGroup : UnregisteredMetricsGroup, IOperatorMetricGroup
    {
        public IOperatorIOMetricGroup IOMetricGroup => new UnregisteredOperatorIOMetricGroup();
    }

    private sealed class UnregisteredOperatorIOMetricGroup : UnregisteredMetricsGroup, IOperatorIOMetricGroup
    {
        public ICounter NumRecordsInCounter => new SimpleCounter();

        public ICounter NumRecordsOutCounter => new SimpleCounter();

        public ICounter NumBytesInCounter => new SimpleCounter();

        public ICounter NumBytesOutCounter => new SimpleCounter();
    }
}
