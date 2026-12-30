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

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>Metric group which forwards all registration calls to its parent metric group.</summary>
/// <typeparam name="TParent">Type of the parent metric group</typeparam>
public class ProxyMetricGroup<TParent> : IMetricGroup
    where TParent : IMetricGroup
{
    public ProxyMetricGroup(TParent parentMetricGroup)
    {
        ArgumentNullException.ThrowIfNull(parentMetricGroup);
        ParentMetricGroup = parentMetricGroup;
    }

    protected TParent ParentMetricGroup { get; }

    public ICounter Counter(string name) => ParentMetricGroup.Counter(name);

    public TCounter Counter<TCounter>(string name, TCounter counter)
        where TCounter : ICounter =>
        ParentMetricGroup.Counter(name, counter);

    public IGauge<T> Gauge<T>(string name, IGauge<T> gauge) => ParentMetricGroup.Gauge(name, gauge);

    public THistogram Histogram<THistogram>(string name, THistogram histogram)
        where THistogram : IHistogram =>
        ParentMetricGroup.Histogram(name, histogram);

    public TMeter Meter<TMeter>(string name, TMeter meter)
        where TMeter : IMeter =>
        ParentMetricGroup.Meter(name, meter);

    public IMetricGroup AddGroup(string name) => ParentMetricGroup.AddGroup(name);

    public IMetricGroup AddGroup(string key, string value) => ParentMetricGroup.AddGroup(key, value);

    public virtual string[] GetScopeComponents() => ParentMetricGroup.GetScopeComponents();

    public virtual IDictionary<string, string> GetAllVariables() => ParentMetricGroup.GetAllVariables();

    public virtual string GetMetricIdentifier(string metricName) =>
        ParentMetricGroup.GetMetricIdentifier(metricName);

    public virtual string GetMetricIdentifier(string metricName, ICharacterFilter filter) =>
        ParentMetricGroup.GetMetricIdentifier(metricName, filter);
}
