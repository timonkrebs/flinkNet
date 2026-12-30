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

using System.Collections.Immutable;
using FlinkNet.Metrics;

namespace FlinkNet.Tests.TestUtils;

/// <summary>A metric group that collects the registered metrics, with the names of the subgroups as
/// prefix.</summary>
public sealed class RecordingMetricGroup(
    IDictionary<string, IMetric> metrics, string prefix = "") : IMetricGroup
{
    public ICounter Counter(string name) => Counter(name, new SimpleCounter());

    public TCounter Counter<TCounter>(string name, TCounter counter)
        where TCounter : ICounter => Add(name, counter);

    public IGauge<T> Gauge<T>(string name, IGauge<T> gauge) => Add(name, gauge);

    public THistogram Histogram<THistogram>(string name, THistogram histogram)
        where THistogram : IHistogram => Add(name, histogram);

    public TMeter Meter<TMeter>(string name, TMeter meter)
        where TMeter : IMeter => Add(name, meter);

    public IMetricGroup AddGroup(string name) => new RecordingMetricGroup(metrics, prefix + name + ".");

    public IMetricGroup AddGroup(string key, string value) => AddGroup(key).AddGroup(value);

    public string[] GetScopeComponents() => prefix.Split('.', StringSplitOptions.RemoveEmptyEntries);

    public IDictionary<string, string> GetAllVariables() => ImmutableDictionary<string, string>.Empty;

    public string GetMetricIdentifier(string metricName) => prefix + metricName;

    public string GetMetricIdentifier(string metricName, ICharacterFilter filter) =>
        filter.FilterCharacters(prefix + metricName);

    private T Add<T>(string name, T metric)
        where T : IMetric
    {
        metrics.Add(prefix + name, metric);
        return metric;
    }
}
