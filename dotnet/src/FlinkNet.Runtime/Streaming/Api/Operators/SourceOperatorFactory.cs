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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Configuration;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.TaskManager;

namespace FlinkNet.Streaming.Api.Operators;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Creates factories of source operators, so that the types don't have to be written.</summary>
public static class SourceOperatorFactory
{
    /// <inheritdoc cref="SourceOperatorFactory{TOut,TSplit,TEnumChk}(ISource{TOut,TSplit,TEnumChk},
    /// IWatermarkStrategy{TOut}, bool)"/>
    public static SourceOperatorFactory<TOut, TSplit, TEnumChk> Create<TOut, TSplit, TEnumChk>(
        ISource<TOut, TSplit, TEnumChk> source,
        IWatermarkStrategy<TOut> watermarkStrategy,
        bool emitProgressiveWatermarks = true)
        where TSplit : ISourceSplit =>
        new(source, watermarkStrategy, emitProgressiveWatermarks);
}

/// <summary>
/// The Factory class for <see cref="SourceOperator{TOut,TSplit}"/>.
///
/// <para>PORT NOTE: Java's factory doesn't have the types of the splits and of the checkpoints of the
/// enumerator as parameters, and ignores them with casts. The factory can't create the coordinator of the
/// source yet.</para>
/// </summary>
/// <typeparam name="TOut">The type of the records.</typeparam>
/// <typeparam name="TSplit">The type of the splits.</typeparam>
/// <typeparam name="TEnumChk">The type of the checkpoints of the enumerator.</typeparam>
public class SourceOperatorFactory<TOut, TSplit, TEnumChk> : AbstractStreamOperatorFactory<TOut>
    where TSplit : ISourceSplit
{
    private readonly ISource<TOut, TSplit, TEnumChk> _source;

    /// <summary>The event time setup (timestamp assigners, watermark generators, etc.).</summary>
    private readonly IWatermarkStrategy<TOut> _watermarkStrategy;

    /// <summary>Whether to emit intermediate watermarks or only one final watermark at the end of
    /// input.</summary>
    private readonly bool _emitProgressiveWatermarks;

    /// <param name="source">Creates the readers.</param>
    /// <param name="watermarkStrategy">Creates the timestamps and watermarks.</param>
    /// <param name="emitProgressiveWatermarks">Whether to emit intermediate watermarks or only one final
    /// watermark at the end of input.</param>
    public SourceOperatorFactory(
        ISource<TOut, TSplit, TEnumChk> source,
        IWatermarkStrategy<TOut> watermarkStrategy,
        bool emitProgressiveWatermarks = true)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(watermarkStrategy);
        _source = source;
        _watermarkStrategy = watermarkStrategy;
        _emitProgressiveWatermarks = emitProgressiveWatermarks;
    }

    public Boundedness Boundedness => _source.Boundedness;

    public override IStreamOperator<TOut> CreateStreamOperator(StreamOperatorParameters<TOut> parameters)
    {
        OperatorID operatorId = parameters.StreamConfig.OperatorID;
        ITaskManagerRuntimeInfo taskManagerInfo = parameters.ContainingTask.Environment.TaskManagerInfo;
        Configuration jobConfiguration = parameters.ContainingTask.JobConfiguration;
        var sourceOperator = new SourceOperator<TOut, TSplit>(
            parameters,
            _source.CreateReader,
            parameters.OperatorEventDispatcher.GetOperatorEventGateway(operatorId),
            _source.GetSplitSerializer(),
            _watermarkStrategy,
            parameters.ProcessingTimeService,
            taskManagerInfo.Configuration,
            taskManagerInfo.TaskManagerExternalAddress,
            _emitProgressiveWatermarks,
            parameters.ContainingTask.CanEmitBatchOfRecords,
            _source is ISupportsSplitReassignmentOnRecovery,
            CheckpointingOptions.IsCheckpointingEnabled(jobConfiguration)
                && jobConfiguration.Get(CheckpointingOptions.PauseSourcesUntilFirstCheckpoint));
        parameters.OperatorEventDispatcher.RegisterEventHandler(operatorId, sourceOperator);
        return sourceOperator;
    }

    public override Type StreamOperatorClass => typeof(SourceOperator<TOut, TSplit>);

    public override bool IsStreamSource => true;

    public override bool IsOutputTypeConfigurable => _source is IOutputTypeConfigurable<TOut>;

    public override void SetOutputType(TypeInformation<TOut> type, ExecutionConfig executionConfig) =>
        (_source as IOutputTypeConfigurable<TOut>)?.SetOutputType(type, executionConfig);
}
