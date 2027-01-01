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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// Creates the operators of a chain that are described by the configuration of a task, and the outputs that
/// connect them.
///
/// <para>PORT NOTE: this is a part of <c>OperatorChain</c> in Java. The types of the records that the
/// operators pass to each other are only known at run time, so visitors create the operators and
/// outputs.</para>
/// </summary>
/// <typeparam name="TOut">The type of elements that the main operator sends to the chain.</typeparam>
internal sealed class OperatorChainBuilder<TOut>
{
    private readonly StreamTask _containingTask;

    private readonly IRecordWriterDelegate<SerializationDelegate<StreamElement>> _recordWriterDelegate;

    private readonly Dictionary<int, StreamConfig> _chainedConfigs;

    private readonly Dictionary<IntermediateDataSetID, int> _outputIndices = [];

    private readonly RecordWriterOutput[] _streamOutputs;

    private readonly List<StreamOperatorWrapper> _allOperatorWrappers = [];

    /// <exception cref="StreamTaskException">If the configuration is not valid.</exception>
    public OperatorChainBuilder(
        StreamTask containingTask,
        IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriterDelegate)
    {
        _containingTask = containingTask;
        _recordWriterDelegate = recordWriterDelegate;
        OperatorEventDispatcher =
            new OperatorEventDispatcherImpl(containingTask.Environment.OperatorCoordinatorEventGateway);

        StreamConfig configuration = containingTask.Configuration;
        IStreamOperatorFactory<TOut>? operatorFactory =
            configuration.GetStreamOperatorFactory<IStreamOperatorFactory<TOut>>();
        NumberOfInputs = configuration.GetInputs().Length;

        // we read the chained configs, and the order of record writer registrations by output name
        _chainedConfigs = configuration.GetTransitiveChainedTaskConfigsWithSelf();
        foreach (NonChainedOutput output in configuration.GetVertexNonChainedOutputs())
        {
            _outputIndices.Add(output.DataSetId, _outputIndices.Count);
        }

        _streamOutputs = new RecordWriterOutput[_outputIndices.Count];

        // from here on, we need to make sure that the output writers are shut down again on failure
        bool success = false;
        try
        {
            // we create the chain of operators and grab the collector that leads into the chain
            MainOperatorOutput =
                CreateOutputCollector<TOut>(configuration, shouldAddMetric: operatorFactory is not null);

            if (operatorFactory is not null)
            {
                // add main operator to end of chain
                MainOperatorWrapper =
                    CreateOperator(operatorFactory, configuration, MainOperatorOutput, isHead: true);
            }

            foreach ((IntermediateDataSetID dataSetId, int index) in _outputIndices)
            {
                if (_streamOutputs[index] is null)
                {
                    throw new StreamTaskException(
                        $"No operator sends its records to the output {dataSetId}.");
                }
            }

            success = true;
        }
        finally
        {
            // make sure we clean up after ourselves in case of a failure after acquiring the first resources
            if (!success)
            {
                foreach (RecordWriterOutput? output in _streamOutputs)
                {
                    output?.Close();
                }
            }
        }
    }

    public OperatorEventDispatcherImpl OperatorEventDispatcher { get; }

    public int NumberOfInputs { get; }

    public IWatermarkGaugeExposingOutput<StreamRecord<TOut>> MainOperatorOutput { get; }

    /// <summary>The first operator of the chain. It is null if the task has no operators.</summary>
    public StreamOperatorWrapper? MainOperatorWrapper { get; }

    /// <summary>All operators, from the last to the first one.</summary>
    public IReadOnlyList<StreamOperatorWrapper> AllOperatorWrappers => _allOperatorWrappers;

    /// <summary>The outputs to other tasks, in the order of the record writers.</summary>
    public IReadOnlyList<RecordWriterOutput> StreamOutputs => _streamOutputs;

    private bool IsObjectReuseEnabled => _containingTask.ExecutionConfig.IsObjectReuseEnabled;

    /// <summary>Creates the output of an operator, together with all operators that follow in the
    /// chain.</summary>
    /// <param name="operatorConfig">The configuration of the operator.</param>
    /// <param name="shouldAddMetric">Whether the records that the operator sends are counted.</param>
    /// <typeparam name="T">The output type of the operator.</typeparam>
    /// <remarks>PORT NOTE: if an operator has several outputs, Java lets the first operator that is chained
    /// to it count the records. If that one reads a side output, all other records are missing in the
    /// metric.</remarks>
    private IWatermarkGaugeExposingOutput<StreamRecord<T>> CreateOutputCollector<T>(
        StreamConfig operatorConfig, bool shouldAddMetric)
    {
        IReadOnlyList<NonChainedOutput> nonChainedOutputs = operatorConfig.GetOperatorNonChainedOutputs();
        IReadOnlyList<StreamEdge> chainedOutputs = operatorConfig.GetChainedOutputs();

        if (nonChainedOutputs.Count == 0 && chainedOutputs.Count == 1)
        {
            // the only output can count the records itself, which saves a call per record
            return CreateChainedOutput<T>(
                operatorConfig,
                chainedOutputs[0],
                shouldAddMetric ? GetOperatorRecordsOutCounter(operatorConfig) : null);
        }

        IWatermarkGaugeExposingOutput<StreamRecord<T>> result;
        if (nonChainedOutputs.Count == 1 && chainedOutputs.Count == 0)
        {
            // only if this is a single RecordWriterOutput, reuse its numRecordOut for task.
            RecordWriterOutput<T> output = CreateStreamOutput<T>(operatorConfig, nonChainedOutputs[0]);
            output.NumRecordsOut = CreateNumRecordsOutCounter();
            result = output;
        }
        else
        {
            // send to N outputs. Note that this includes the special case of sending to zero outputs
            IOutputWithChainingCheck<StreamRecord<T>>[] allOutputs =
            [
                .. nonChainedOutputs.Select(output => CreateStreamOutput<T>(operatorConfig, output)),
                .. chainedOutputs.Select(edge => CreateChainedOutput<T>(operatorConfig, edge, null)),
            ];

            // This is the inverse of creating the normal ChainingOutput. If the chaining output does not copy
            // we need to copy in the broadcast output, otherwise multi-chaining would not work correctly.
            result = new BroadcastingOutputCollector<T>(
                allOutputs, CreateNumRecordsOutCounter(), copyRecords: IsObjectReuseEnabled);
        }

        return shouldAddMetric
            ? new CountingOutput<T>(result, GetOperatorRecordsOutCounter(operatorConfig))
            : result;
    }

    /// <summary>Creates an output to other tasks.</summary>
    /// <typeparam name="T">The output type of the operator.</typeparam>
    private RecordWriterOutput<T> CreateStreamOutput<T>(
        StreamConfig operatorConfig, NonChainedOutput streamOutput)
    {
        if (!_outputIndices.TryGetValue(streamOutput.DataSetId, out int index))
        {
            throw new StreamTaskException(
                $"The operator '{operatorConfig.OperatorName}' sends records to {streamOutput.DataSetId}, "
                    + "which is not an output of the task.");
        }

        TypeSerializer<StreamElement> serializer =
            streamOutput.OutputTag?.Accept(new SideOutputSerializerFactory(operatorConfig))
                ?? new StreamElementSerializer<T>(
                    operatorConfig.GetTypeSerializerOut<T>() ?? throw MissingSerializer(operatorConfig));
        var output = new RecordWriterOutput<T>(
            _recordWriterDelegate.GetRecordWriter(index),
            serializer,
            streamOutput.OutputTag,
            streamOutput.SupportsUnalignedCheckpoints);
        _streamOutputs[index] = output;
        return output;
    }

    private static StreamTaskException MissingSerializer(StreamConfig operatorConfig) =>
        new($"The operator '{operatorConfig.OperatorName}' sends records to other tasks, but has no "
            + "serializer for them.");

    /// <summary>Creates the operator that follows on another one, and the output that connects
    /// them.</summary>
    /// <param name="prevOperatorConfig">The configuration of the operator that sends the records.</param>
    /// <param name="edge">The connection to the next operator.</param>
    /// <param name="prevNumRecordsOut">Counts the sent records, or null if they are already
    /// counted.</param>
    /// <typeparam name="T">The output type of the operator that sends the records.</typeparam>
    private IOutputWithChainingCheck<StreamRecord<T>> CreateChainedOutput<T>(
        StreamConfig prevOperatorConfig, StreamEdge edge, ICounter? prevNumRecordsOut)
    {
        if (!_chainedConfigs.TryGetValue(edge.TargetId, out StreamConfig? operatorConfig))
        {
            throw new StreamTaskException(
                $"There is no configuration for the operator that is chained by the edge {edge}.");
        }

        IStreamOperatorFactory operatorFactory =
            operatorConfig.GetStreamOperatorFactory<IStreamOperatorFactory>()
                ?? throw new StreamTaskException(
                    $"The configuration of '{operatorConfig.OperatorName}' has no operator.");

        // create the output that the operator writes to first. this may recursively create more operators
        IStreamOperator @operator = operatorFactory.Accept(new OperatorFactory(this, operatorConfig));

        IOutputWithChainingCheck<StreamRecord<T>> output = edge.OutputTag is null
            ? new ChainingOutput<T>(
                AsInput<T>(@operator, operatorConfig, prevOperatorConfig),
                GetInputSerializer<T>(operatorConfig),
                prevNumRecordsOut,
                @operator.MetricGroup)
            : edge.OutputTag.Accept(
                new SideOutputFactory<T>(
                    this, @operator, operatorConfig, prevOperatorConfig, prevNumRecordsOut));

        // wrap watermark gauges since registered metrics must be unique
        @operator.MetricGroup.Gauge(
            MetricNames.IoCurrentInputWatermark, new FuncGauge<long>(output.WatermarkGauge.GetValue));
        return output;
    }

    private static IInput<TIn> AsInput<TIn>(
        IStreamOperator @operator, StreamConfig operatorConfig, StreamConfig prevOperatorConfig) =>
        @operator as IInput<TIn>
            ?? throw new StreamTaskException(
                $"The operator '{operatorConfig.OperatorName}' can't be chained to "
                    + $"'{prevOperatorConfig.OperatorName}', since {@operator.GetType()} has no input for "
                    + $"records of the type {typeof(TIn)}.");

    /// <summary>The serializer that copies the records for an operator, or null if the operator can get the
    /// same objects as the previous one.</summary>
    private TypeSerializer<TIn>? GetInputSerializer<TIn>(StreamConfig operatorConfig) =>
        IsObjectReuseEnabled ? null : operatorConfig.GetTypeSerializerIn<TIn>(0);

    /// <summary>Create and return a single operator from the given <paramref name="operatorConfig"/> that
    /// will be producing records to the <paramref name="output"/>.</summary>
    private StreamOperatorWrapper CreateOperator<T>(
        IStreamOperatorFactory<T> operatorFactory,
        StreamConfig operatorConfig,
        IWatermarkGaugeExposingOutput<StreamRecord<T>> output,
        bool isHead)
    {
        // now create the operator and give it the output collector to write its output to
        (IStreamOperator<T> @operator, IProcessingTimeService? processingTimeService) =
            StreamOperatorFactoryUtil.CreateOperator(
                operatorFactory, _containingTask, operatorConfig, output, OperatorEventDispatcher);

        @operator.MetricGroup.Gauge(
            MetricNames.IoCurrentOutputWatermark, new FuncGauge<long>(output.WatermarkGauge.GetValue));

        var operatorWrapper = new StreamOperatorWrapper(
            @operator,
            processingTimeService,
            _containingTask.MailboxExecutorFactory.CreateExecutor(operatorConfig.ChainIndex),
            isHead);
        _allOperatorWrappers.Add(operatorWrapper);
        return operatorWrapper;
    }

    /// <summary>
    /// Get the numRecordsOut counter for the operator represented by the given config.
    ///
    /// <para>PORT NOTE: Java doesn't count the records that the writer of a sink sends to its committer,
    /// since this metric is the number of records written to the external system (see FLIP-33). This follows
    /// with the operators of sinks.</para>
    /// </summary>
    private ICounter GetOperatorRecordsOutCounter(StreamConfig operatorConfig) =>
        _containingTask.Environment.MetricGroup
            .GetOrAddOperator(
                operatorConfig.OperatorID,
                operatorConfig.OperatorName,
                operatorConfig.GetAdditionalMetricVariables())
            .IOMetricGroup
            .NumRecordsOutCounter;

    private SimpleCounter CreateNumRecordsOutCounter()
    {
        var counter = new SimpleCounter();
        _containingTask.Environment.MetricGroup.IOMetricGroup.ReuseRecordsOutputCounter(counter);
        return counter;
    }

    // ------------------------------------------------------------------------
    //  Parts that depend on a type that is only known at run time
    // ------------------------------------------------------------------------

    /// <summary>Creates an operator, after those that follow it.</summary>
    private sealed class OperatorFactory(OperatorChainBuilder<TOut> builder, StreamConfig operatorConfig)
        : IStreamOperatorFactoryVisitor<IStreamOperator>
    {
        public IStreamOperator Visit<T>(IStreamOperatorFactory<T> factory)
        {
            IWatermarkGaugeExposingOutput<StreamRecord<T>> output =
                builder.CreateOutputCollector<T>(operatorConfig, shouldAddMetric: true);
            return builder.CreateOperator(factory, operatorConfig, output, isHead: false).StreamOperator;
        }
    }

    /// <summary>Connects an operator with a side output of the previous one.</summary>
    /// <typeparam name="T">The output type of the previous operator.</typeparam>
    private sealed class SideOutputFactory<T>(
        OperatorChainBuilder<TOut> builder,
        IStreamOperator @operator,
        StreamConfig operatorConfig,
        StreamConfig prevOperatorConfig,
        ICounter? prevNumRecordsOut)
        : IOutputTagVisitor<IOutputWithChainingCheck<StreamRecord<T>>>
    {
        public IOutputWithChainingCheck<StreamRecord<T>> Visit<TSide>(OutputTag<TSide> outputTag) =>
            new ChainingSideOutput<T, TSide>(
                AsInput<TSide>(@operator, operatorConfig, prevOperatorConfig),
                builder.GetInputSerializer<TSide>(operatorConfig),
                prevNumRecordsOut,
                @operator.MetricGroup,
                outputTag);
    }

    /// <summary>Creates the serializer for the records of a side output.</summary>
    private sealed class SideOutputSerializerFactory(StreamConfig operatorConfig)
        : IOutputTagVisitor<TypeSerializer<StreamElement>>
    {
        public TypeSerializer<StreamElement> Visit<TSide>(OutputTag<TSide> outputTag) =>
            new StreamElementSerializer<TSide>(
                operatorConfig.GetTypeSerializerSideOut(outputTag)
                    ?? throw MissingSerializer(operatorConfig));
    }
}
