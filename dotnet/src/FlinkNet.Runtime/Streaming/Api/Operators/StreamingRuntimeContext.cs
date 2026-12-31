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
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Api.Common.ExternalResource;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Functions.Util;
using FlinkNet.Api.Common.State;
using FlinkNet.Configuration;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExternalResource;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Runtime.Tasks;
using V2 = FlinkNet.Api.Common.State.V2;

namespace FlinkNet.Streaming.Api.Operators;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Implementation of the <see cref="IRuntimeContext"/>, for streaming operators.
///
/// <para>PORT NOTE: the providers of input splits and of global aggregates follow with the tasks.</para>
/// </summary>
[Internal]
public class StreamingRuntimeContext : AbstractRuntimeUDFContext, ISerializerFactory
{
    /// <summary>The task environment running the operator.</summary>
    private readonly IEnvironment _taskEnvironment;

    private readonly IExternalResourceInfoProvider _externalResourceInfoProvider;

    private IKeyedStateStore? _keyedStateStore;

    public StreamingRuntimeContext(
        IEnvironment env,
        IDictionary<string, IAccumulator> accumulators,
        IOperatorMetricGroup operatorMetricGroup,
        OperatorID operatorID,
        IProcessingTimeService processingTimeService,
        IKeyedStateStore? keyedStateStore,
        IExternalResourceInfoProvider externalResourceInfoProvider)
        : base(
            env.JobInfo,
            env.TaskInfo,
            env.ExecutionConfig,
            accumulators,
            env.DistributedCacheEntries,
            operatorMetricGroup)
    {
        ArgumentNullException.ThrowIfNull(operatorID);
        _taskEnvironment = env;
        OperatorUniqueID = operatorID.ToString();
        ProcessingTimeService = processingTimeService;
        _keyedStateStore = keyedStateStore;
        _externalResourceInfoProvider = externalResourceInfoProvider;
    }

    public void SetKeyedStateStore(IKeyedStateStore? keyedStateStore) => _keyedStateStore = keyedStateStore;

    // ------------------------------------------------------------------------

    public IProcessingTimeService ProcessingTimeService { get; }

    /// <summary>
    /// Returned value is guaranteed to be unique between operators within the same job and to be stable and
    /// the same across job submissions.
    ///
    /// <para>This operation is currently only supported in Streaming (DataStream) contexts.</para>
    /// </summary>
    public string OperatorUniqueID { get; }

    /// <summary>The task manager runtime info of the task manager running this stream task.</summary>
    public ITaskManagerRuntimeInfo TaskManagerRuntimeInfo => _taskEnvironment.TaskManagerInfo;

    public Configuration JobConfiguration => _taskEnvironment.JobConfiguration;

    public JobType JobType => _taskEnvironment.JobType;

    /// <inheritdoc/>
    public override CancellationToken CancellationToken => _taskEnvironment.CancellationToken;

    public override IReadOnlySet<IExternalResourceInfo> GetExternalResourceInfos(string resourceName) =>
        _externalResourceInfoProvider.GetExternalResourceInfos(resourceName);

    // ------------------------------------------------------------------------
    //  key/value state
    // ------------------------------------------------------------------------

    public override IValueState<T> GetState<T>(ValueStateDescriptor<T> stateProperties) =>
        GetKeyedStateStore(stateProperties).GetState(stateProperties);

    public override IListState<T> GetListState<T>(ListStateDescriptor<T> stateProperties) =>
        GetKeyedStateStore(stateProperties).GetListState(stateProperties);

    public override IReducingState<T> GetReducingState<T>(ReducingStateDescriptor<T> stateProperties) =>
        GetKeyedStateStore(stateProperties).GetReducingState(stateProperties);

    public override IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
        AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties) =>
        GetKeyedStateStore(stateProperties).GetAggregatingState(stateProperties);

    public override IMapState<TKey, TValue> GetMapState<TKey, TValue>(
        MapStateDescriptor<TKey, TValue> stateProperties) =>
        GetKeyedStateStore(stateProperties).GetMapState(stateProperties);

    /// <summary>Returns the keyed state after it has set the serializer of the descriptor.</summary>
    private IKeyedStateStore GetKeyedStateStore(StateDescriptor stateDescriptor)
    {
        ArgumentNullException.ThrowIfNull(stateDescriptor);
        IKeyedStateStore keyedStateStore = _keyedStateStore
            ?? throw NewNotKeyedException(stateDescriptor.Name, stateDescriptor.Type);
        stateDescriptor.InitializeSerializerUnlessSet(this);
        return keyedStateStore;
    }

    public override V2.IValueState<T> GetState<T>(V2.ValueStateDescriptor<T> stateProperties) =>
        GetValueState(stateProperties);

    public V2.IValueState<T> GetValueState<T>(V2.ValueStateDescriptor<T> stateProperties) =>
        GetKeyedStateStore(stateProperties).GetValueState(stateProperties);

    public override V2.IListState<T> GetListState<T>(V2.ListStateDescriptor<T> stateProperties) =>
        GetKeyedStateStore(stateProperties).GetListState(stateProperties);

    public override V2.IMapState<TKey, TValue> GetMapState<TKey, TValue>(
        V2.MapStateDescriptor<TKey, TValue> stateProperties) =>
        GetKeyedStateStore(stateProperties).GetMapState(stateProperties);

    public override V2.IReducingState<T> GetReducingState<T>(V2.ReducingStateDescriptor<T> stateProperties) =>
        GetKeyedStateStore(stateProperties).GetReducingState(stateProperties);

    public override V2.IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
        V2.AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties) =>
        GetKeyedStateStore(stateProperties).GetAggregatingState(stateProperties);

    private IKeyedStateStore GetKeyedStateStore(V2.StateDescriptor stateDescriptor)
    {
        ArgumentNullException.ThrowIfNull(stateDescriptor);
        IKeyedStateStore keyedStateStore = _keyedStateStore
            ?? throw NewNotKeyedException(stateDescriptor.StateId, stateDescriptor.Type);
        stateDescriptor.InitializeSerializerUnlessSet(this);
        return keyedStateStore;
    }

    /// <summary>PORT NOTE: Java throws a <c>NullPointerException</c>, although <see cref="IRuntimeContext"/>
    /// documents the <c>UnsupportedOperationException</c>.</summary>
    private static NotSupportedException NewNotKeyedException<TType>(string name, TType type)
        where TType : struct, Enum =>
        new($"Keyed state '{name}' with type {ConfigurationUtils.GetEnumName(type)} can only be used on a "
            + "'keyed stream', i.e., after a 'KeyBy()' operation.");
}
