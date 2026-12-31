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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Metrics.Dump;
using FlinkNet.Runtime.Metrics.Scope;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>
/// Abstract <see cref="IMetricGroup"/> that contains key functionality for adding metrics and groups.
///
/// <para><b>IMPORTANT IMPLEMENTATION NOTE</b></para>
///
/// <para>This class uses locks for adding and removing metrics objects. This is done to prevent resource
/// leaks in the presence of concurrently closing a group and adding metrics and subgroups. Since closing
/// groups recursively closes the subgroups, the lock acquisition order must be strictly from parent group to
/// subgroup. If at any point, a subgroup holds its group lock and calls a parent method that also acquires
/// the lock, it will create a deadlock condition.</para>
///
/// <para>An AbstractMetricGroup can be closed. Upon closing, the group de-register all metrics from any
/// metrics reporter and any internal maps. Note that even closed metrics groups return Counters, Gauges, etc
/// to the code, to prevent exceptions in the monitored code. These metrics simply do not get reported any
/// more, when created on a closed group.</para>
///
/// <para>PORT NOTE: Java's type parameter for the parent is left out. The classes whose parent has a certain
/// type have a property for it.</para>
/// </summary>
[Internal]
public abstract class AbstractMetricGroup : IMetricGroup
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(IMetricGroup));

    /// <summary>The parent group containing this group.</summary>
    private readonly AbstractMetricGroup? _parent;

    /// <summary>The variables without those that a reporter excludes, for each reporter, lazily
    /// computed.</summary>
    private readonly IDictionary<string, string>?[] _reporterVariables;

    /// <summary>All metrics that are directly contained in this group.</summary>
    private readonly Dictionary<string, IMetric> _metrics = [];

    /// <summary>All metric subgroups of this group.</summary>
    private readonly Dictionary<string, AbstractMetricGroup> _groups = [];

    /// <summary>The metrics scope represented by this group. For example ["host-7", "taskmanager-2",
    /// "window_word_count", "my-mapper" ].</summary>
    private readonly string[] _scopeComponents;

    /// <summary>Array containing the metrics scope represented by this group for each reporter, as a
    /// concatenated string, lazily computed. For example:
    /// "host-7.taskmanager-2.window_word_count.my-mapper"</summary>
    private readonly string?[] _scopeStrings;

    /// <summary>The logical metrics scope represented by this group for each reporter, as a concatenated
    /// string, lazily computed. For example: "taskmanager.job.task"</summary>
    private readonly string?[] _logicalScopeStrings;

    /// <summary>The map containing all variables and their associated values, lazily computed.</summary>
    private volatile IDictionary<string, string>? _variables;

    /// <summary>The metrics query service scope represented by this group, lazily computed.</summary>
    private QueryScopeInfo? _queryServiceScopeInfo;

    /// <summary>Flag indicating whether this group has been closed.</summary>
    private volatile bool _closed;

    protected AbstractMetricGroup(IMetricRegistry registry, string[] scope, AbstractMetricGroup? parent)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(scope);
        Registry = registry;
        _scopeComponents = scope;
        _parent = parent;
        _scopeStrings = new string?[registry.NumberReporters];
        _logicalScopeStrings = new string?[registry.NumberReporters];
        _reporterVariables = new IDictionary<string, string>?[registry.NumberReporters];
    }

    /// <summary>Indicates which child group should be created.</summary>
    protected enum ChildType
    {
        /// <summary>Used to create a <see cref="GenericKeyMetricGroup"/>.</summary>
        Key,

        /// <summary>Used to create a <see cref="GenericValueMetricGroup"/>.</summary>
        Value,

        /// <summary>Used to create a <see cref="GenericMetricGroup"/>.</summary>
        Generic,
    }

    /// <summary>The registry that this metrics group belongs to.</summary>
    protected IMetricRegistry Registry { get; }

    /// <summary>The lock of this group, see the note about the class.</summary>
    protected object Lock { get; } = new();

    public bool IsClosed => _closed;

    // ------------------------------------------------------------------------
    //  Scope
    // ------------------------------------------------------------------------

    public IDictionary<string, string> GetAllVariables() => _variables ??= CreateVariables([]);

    /// <summary>
    /// Returns the variables for a reporter, without those that it excludes.
    ///
    /// <para>PORT NOTE: the index can be invalid, if the variables are retrieved outside of a reporter. Java
    /// stores the result for calls without excluded variables then, which would miss some of them.</para>
    /// </summary>
    public IDictionary<string, string> GetAllVariables(
        int reporterIndex, IReadOnlySet<string> excludedVariables)
    {
        if (excludedVariables.Count == 0)
        {
            // this is the default, we re-use the general variables map to save space
            return GetAllVariables();
        }
        if (reporterIndex < 0 || reporterIndex >= _reporterVariables.Length)
        {
            return CreateVariables(excludedVariables);
        }

        IDictionary<string, string>? variables = Volatile.Read(ref _reporterVariables[reporterIndex]);
        if (variables == null)
        {
            variables = CreateVariables(excludedVariables);
            Volatile.Write(ref _reporterVariables[reporterIndex], variables);
        }
        return variables;
    }

    private Dictionary<string, string> CreateVariables(IEnumerable<string> excludedVariables)
    {
        var variables = new Dictionary<string, string>();
        PutVariables(variables);
        if (_parent != null)
        {
            // explicitly call GetAllVariables() to prevent cascading caching operations upstream, to prevent
            // caching in groups which are never directly passed to reporters
            foreach ((string name, string value) in _parent.GetAllVariables())
            {
                variables[name] = value;
            }
        }
        foreach (string excluded in excludedVariables)
        {
            variables.Remove(excluded);
        }
        return variables;
    }

    /// <summary>Enters all variables specific to this group and their associated values into the
    /// map.</summary>
    /// <param name="variables">map to enter variables and their values into</param>
    protected virtual void PutVariables(IDictionary<string, string> variables)
    {
    }

    /// <summary>Returns the logical scope of this group, for example <c>"taskmanager.job.task"</c>.</summary>
    /// <param name="filter">character filter which is applied to the scope components</param>
    /// <returns>logical scope</returns>
    public string GetLogicalScope(ICharacterFilter filter) => GetLogicalScope(filter, Registry.Delimiter);

    /// <inheritdoc cref="GetLogicalScope(ICharacterFilter)"/>
    /// <param name="filter">character filter which is applied to the scope components</param>
    /// <param name="delimiter">delimiter to use for concatenating scope components</param>
    public string GetLogicalScope(ICharacterFilter filter, char delimiter) =>
        GetLogicalScope(filter, delimiter, -1);

    /// <inheritdoc cref="GetLogicalScope(ICharacterFilter)"/>
    /// <param name="filter">character filter which is applied to the scope components</param>
    /// <param name="delimiter">delimiter to use for concatenating scope components</param>
    /// <param name="reporterIndex">index of the reporter</param>
    internal string GetLogicalScope(ICharacterFilter filter, char delimiter, int reporterIndex) =>
        reporterIndex < 0 || reporterIndex >= _logicalScopeStrings.Length
            ? CreateLogicalScope(filter, delimiter)
            : _logicalScopeStrings[reporterIndex] ??= CreateLogicalScope(filter, delimiter);

    protected virtual string CreateLogicalScope(ICharacterFilter filter, char delimiter)
    {
        string groupName = GetGroupName(filter);
        return _parent == null
            ? groupName
            : _parent.GetLogicalScope(filter, delimiter) + delimiter + groupName;
    }

    /// <summary>Returns the name for this group, meaning what kind of entity it represents, for example
    /// "taskmanager".</summary>
    /// <param name="filter">character filter which is applied to the name</param>
    /// <returns>logical name for this group</returns>
    protected internal abstract string GetGroupName(ICharacterFilter filter);

    public string[] GetScopeComponents() => _scopeComponents;

    /// <summary>Returns the metric query service scope for this group.</summary>
    /// <param name="filter">character filter</param>
    /// <returns>query service scope</returns>
    public QueryScopeInfo GetQueryServiceMetricInfo(ICharacterFilter filter) =>
        _queryServiceScopeInfo ??= CreateQueryServiceMetricInfo(filter);

    /// <summary>Creates the metric query service scope for this group.</summary>
    /// <param name="filter">character filter</param>
    /// <returns>query service scope</returns>
    protected internal abstract QueryScopeInfo CreateQueryServiceMetricInfo(ICharacterFilter filter);

    public string GetMetricIdentifier(string metricName) =>
        GetMetricIdentifier(metricName, ICharacterFilter.NoOpFilter);

    public string GetMetricIdentifier(string metricName, ICharacterFilter filter) =>
        GetMetricIdentifier(metricName, filter, -1, Registry.Delimiter);

    /// <summary>Returns the fully qualified metric name using the configured delimiter for the reporter with
    /// the given index, for example
    /// <c>"host-7.taskmanager-2.window_word_count.my-mapper.metricName"</c>.</summary>
    /// <param name="metricName">metric name</param>
    /// <param name="filter">character filter which is applied to the scope components</param>
    /// <param name="reporterIndex">index of the reporter whose delimiter should be used</param>
    /// <param name="delimiter">delimiter to use</param>
    /// <returns>fully qualified metric name</returns>
    public string GetMetricIdentifier(
        string metricName, ICharacterFilter filter, int reporterIndex, char delimiter)
    {
        ArgumentNullException.ThrowIfNull(filter);
        string scope = reporterIndex < 0 || reporterIndex >= _scopeStrings.Length
            ? ScopeFormat.Concat(filter, delimiter, _scopeComponents)
            : _scopeStrings[reporterIndex] ??= ScopeFormat.Concat(filter, delimiter, _scopeComponents);
        return scope + delimiter + filter.FilterCharacters(metricName);
    }

    // ------------------------------------------------------------------------
    //  Closing
    // ------------------------------------------------------------------------

    public virtual void Close()
    {
        using (Synchronized.On(Lock))
        {
            if (_closed)
            {
                return;
            }
            _closed = true;

            // close all subgroups
            foreach (AbstractMetricGroup group in _groups.Values)
            {
                group.Close();
            }
            _groups.Clear();

            // un-register all directly contained metrics
            foreach ((string name, IMetric metric) in _metrics)
            {
                Registry.Unregister(metric, name, this);
            }
            _metrics.Clear();
        }
    }

    // ------------------------------------------------------------------------
    //  Metrics
    // ------------------------------------------------------------------------

    public ICounter Counter(string name) => Counter(name, new SimpleCounter());

    public TCounter Counter<TCounter>(string name, TCounter counter)
        where TCounter : ICounter
    {
        AddMetric(name, counter);
        return counter;
    }

    public IGauge<T> Gauge<T>(string name, IGauge<T> gauge)
    {
        AddMetric(name, gauge);
        return gauge;
    }

    public THistogram Histogram<THistogram>(string name, THistogram histogram)
        where THistogram : IHistogram
    {
        AddMetric(name, histogram);
        return histogram;
    }

    public TMeter Meter<TMeter>(string name, TMeter meter)
        where TMeter : IMeter
    {
        AddMetric(name, meter);
        return meter;
    }

    /// <summary>Adds the given metric to the group and registers it at the registry, if the group is not yet
    /// closed, and if no metric with the same name has been registered before.</summary>
    /// <param name="name">the name to register the metric under</param>
    /// <param name="metric">the metric to register</param>
    protected virtual void AddMetric(string name, IMetric? metric)
    {
        if (metric == null)
        {
            Log.LogWarning(
                "Ignoring attempted registration of a metric due to being null for name {Name}.", name);
            return;
        }

        // add the metric only if the group is still open
        using (Synchronized.On(Lock))
        {
            if (_closed)
            {
                return;
            }

            // we warn in case of a collision, rather than failing, because metrics are tools that should not
            // fail the program when used incorrectly
            if (_metrics.TryAdd(name, metric))
            {
                if (_groups.ContainsKey(name))
                {
                    Log.LogWarning(
                        "Name collision: Adding a metric with the same name as a metric subgroup: '{Name}'."
                            + " Metric might not get properly reported. [{Scope}]",
                        name,
                        string.Join(", ", _scopeComponents));
                }
                Registry.Register(metric, name, this);
            }
            else
            {
                Log.LogWarning(
                    "Name collision: Group already contains a Metric with the name '{Name}'. Metric will not"
                        + " be reported.[{Scope}]",
                    name,
                    string.Join(", ", _scopeComponents));
            }
        }
    }

    // ------------------------------------------------------------------------
    //  Groups
    // ------------------------------------------------------------------------

    public virtual IMetricGroup AddGroup(string name) => AddGroup(name, ChildType.Generic);

    public virtual IMetricGroup AddGroup(string key, string value) =>
        AddGroup(key, ChildType.Key).AddGroup(value, ChildType.Value);

    private AbstractMetricGroup AddGroup(string name, ChildType childType)
    {
        using (Synchronized.On(Lock))
        {
            if (_closed)
            {
                // return a non-registered group that is immediately closed already
                var closedGroup = new GenericMetricGroup(Registry, this, name);
                closedGroup.Close();
                return closedGroup;
            }

            // adding a group with the same name as a metric creates problems in many reporters/dashboards. We
            // warn here, rather than failing, because metrics are tools that should not fail the program when
            // used incorrectly.
            if (_metrics.ContainsKey(name))
            {
                Log.LogWarning(
                    "Name collision: Adding a metric subgroup with the same name as an existing metric:"
                        + " '{Name}'. Metric might not get properly reported. [{Scope}]",
                    name,
                    string.Join(", ", _scopeComponents));
            }

            if (_groups.TryGetValue(name, out AbstractMetricGroup? group) && !group.IsClosed)
            {
                return group;
            }

            // no prior group or closed group with that name
            group = CreateChildGroup(name, childType);
            _groups[name] = group;
            return group;
        }
    }

    protected virtual GenericMetricGroup CreateChildGroup(string name, ChildType childType) =>
        childType == ChildType.Key
            ? new GenericKeyMetricGroup(Registry, this, name)
            : new GenericMetricGroup(Registry, this, name);
}
