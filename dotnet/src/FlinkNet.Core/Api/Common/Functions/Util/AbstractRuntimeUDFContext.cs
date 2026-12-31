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

using System.Collections.ObjectModel;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Api.Common.Cache;
using FlinkNet.Api.Common.ExternalResource;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Metrics.Groups;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Api.Common.Functions.Util;

/// <summary>A standalone implementation of the <see cref="IRuntimeContext"/>, created by runtime UDF
/// operators.</summary>
[Internal]
public abstract class AbstractRuntimeUDFContext : IRuntimeContext
{
    private readonly IJobInfo _jobInfo;

    private readonly ITaskInfo _taskInfo;

    private readonly ExecutionConfig _executionConfig;

    private readonly IDictionary<string, IAccumulator> _accumulators;

    private readonly DistributedCache _distributedCache;

    private readonly IOperatorMetricGroup _metrics;

    protected AbstractRuntimeUDFContext(
        IJobInfo jobInfo,
        ITaskInfo taskInfo,
        ExecutionConfig executionConfig,
        IDictionary<string, IAccumulator> accumulators,
        IReadOnlyDictionary<string, Task<Path>> cpTasks,
        IOperatorMetricGroup metrics)
    {
        ArgumentNullException.ThrowIfNull(jobInfo);
        ArgumentNullException.ThrowIfNull(taskInfo);
        ArgumentNullException.ThrowIfNull(accumulators);
        ArgumentNullException.ThrowIfNull(cpTasks);

        _jobInfo = jobInfo;
        _taskInfo = taskInfo;
        _executionConfig = executionConfig;
        _accumulators = accumulators;
        _distributedCache = new DistributedCache(cpTasks);
        _metrics = metrics;
    }

    public virtual TypeSerializer<T> CreateSerializer<T>(TypeInformation<T> typeInformation) =>
        typeInformation.CreateSerializer(_executionConfig.SerializerConfig);

    public virtual IReadOnlyDictionary<string, string> GetGlobalJobParameters() =>
        new ReadOnlyDictionary<string, string>(_executionConfig.GetGlobalJobParameters().ToMap());

    public virtual bool IsObjectReuseEnabled => _executionConfig.IsObjectReuseEnabled;

    public virtual IOperatorMetricGroup GetMetricGroup() => _metrics;

    public virtual IntCounter GetIntCounter(string name) => GetOrAddAccumulator<IntCounter>(name);

    public virtual LongCounter GetLongCounter(string name) => GetOrAddAccumulator<LongCounter>(name);

    public virtual Histogram GetHistogram(string name) => GetOrAddAccumulator<Histogram>(name);

    public virtual DoubleCounter GetDoubleCounter(string name) => GetOrAddAccumulator<DoubleCounter>(name);

    public virtual void AddAccumulator<TValue, TResult>(
        string name, IAccumulator<TValue, TResult> accumulator)
    {
        if (!_accumulators.TryAdd(name, accumulator))
        {
            throw new NotSupportedException(
                "The accumulator '" + name + "' already exists and cannot be added.");
        }
    }

    public virtual IAccumulator<TValue, TResult>? GetAccumulator<TValue, TResult>(string name) =>
        _accumulators.TryGetValue(name, out IAccumulator? accumulator)
            ? (IAccumulator<TValue, TResult>)accumulator
            : null;

    public abstract IReadOnlySet<IExternalResourceInfo> GetExternalResourceInfos(string resourceName);

    public virtual DistributedCache GetDistributedCache() => _distributedCache;

    public virtual IJobInfo GetJobInfo() => _jobInfo;

    public virtual ITaskInfo GetTaskInfo() => _taskInfo;

    public virtual CancellationToken CancellationToken => CancellationToken.None;

    // ------------------------------------------------------------------------

    private TAccumulator GetOrAddAccumulator<TAccumulator>(string name)
        where TAccumulator : IAccumulator, new()
    {
        if (_accumulators.TryGetValue(name, out IAccumulator? accumulator))
        {
            AccumulatorHelper.CompareAccumulatorTypes(name, accumulator.GetType(), typeof(TAccumulator));
        }
        else
        {
            accumulator = new TAccumulator();
            _accumulators[name] = accumulator;
        }
        return (TAccumulator)accumulator;
    }

    // ------------------------------------------------------------------------

    public virtual IValueState<T> GetState<T>(ValueStateDescriptor<T> stateProperties) =>
        throw NotKeyed();

    public virtual IListState<T> GetListState<T>(ListStateDescriptor<T> stateProperties) =>
        throw NotKeyed();

    public virtual IReducingState<T> GetReducingState<T>(ReducingStateDescriptor<T> stateProperties) =>
        throw NotKeyed();

    public virtual IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
        AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties) =>
        throw NotKeyed();

    public virtual IMapState<TKey, TValue> GetMapState<TKey, TValue>(
        MapStateDescriptor<TKey, TValue> stateProperties)
        where TKey : notnull =>
        throw NotKeyed();

    public virtual State.V2.IValueState<T> GetState<T>(State.V2.ValueStateDescriptor<T> stateProperties) =>
        throw NotKeyed();

    public virtual State.V2.IListState<T> GetListState<T>(
        State.V2.ListStateDescriptor<T> stateProperties) =>
        throw NotKeyed();

    public virtual State.V2.IReducingState<T> GetReducingState<T>(
        State.V2.ReducingStateDescriptor<T> stateProperties) =>
        throw NotKeyed();

    public virtual State.V2.IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
        State.V2.AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties) =>
        throw NotKeyed();

    public virtual State.V2.IMapState<TKey, TValue> GetMapState<TKey, TValue>(
        State.V2.MapStateDescriptor<TKey, TValue> stateProperties)
        where TKey : notnull =>
        throw NotKeyed();

    private static NotSupportedException NotKeyed() =>
        new("This state is only accessible by functions executed on a KeyedStream");

    [Internal]
    [VisibleForTesting]
    public string GetAllocationIDAsString() => _taskInfo.AllocationIDAsString;
}
