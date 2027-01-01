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

using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Tests.Streaming.Util;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Describes the operators of a task and how they are connected, as the DataStream API does it for a job.
///
/// <para>Stands in for Java's <c>StreamConfigChainer</c>, which can't describe an operator that is followed
/// by several others.</para>
/// </summary>
public sealed class TestChain
{
    private readonly List<IOperatorNode> _operators = [];

    private readonly List<NonChainedOutput> _outputs = [];
    private readonly List<TypeSerializer<StreamElement>?> _outputSerializers = [];

    private interface IOperatorNode
    {
        StreamConfig CreateConfig(Configuration configuration);
    }

    /// <summary>The serializers of what is sent to other tasks, one for each output.</summary>
    public IReadOnlyList<TypeSerializer<StreamElement>?> OutputSerializers => _outputSerializers;

    /// <summary>Adds the main operator.</summary>
    /// <param name="factory">The factory of the operator, or null if the task has no operator.</param>
    /// <param name="outputSerializer">Serializes what the operator sends to its main output.</param>
    /// <param name="inputSerializers">Serialize what the operator reads.</param>
    public Operator<TOut> Main<TOut>(
        IStreamOperatorFactory<TOut>? factory,
        TypeSerializer<TOut>? outputSerializer,
        params TypeSerializer[] inputSerializers) =>
        Main(factory, outputSerializer, new OperatorID(), inputSerializers);

    /// <summary>Adds the main operator.</summary>
    /// <param name="factory">The factory of the operator, or null if the task has no operator.</param>
    /// <param name="outputSerializer">Serializes what the operator sends to its main output.</param>
    /// <param name="operatorId">The id of the operator.</param>
    /// <param name="inputSerializers">Serialize what the operator reads.</param>
    public Operator<TOut> Main<TOut>(
        IStreamOperatorFactory<TOut>? factory,
        TypeSerializer<TOut>? outputSerializer,
        OperatorID operatorId,
        params TypeSerializer[] inputSerializers) =>
        new(this, factory, outputSerializer, inputSerializers, chainIndex: 0) { Id = operatorId };

    /// <summary>Adds the main operator.</summary>
    /// <param name="operator">The operator, which is copied.</param>
    /// <param name="serializer">Serializes the input and the output of the operator.</param>
    public Operator<T> Main<T>(IStreamOperator<T> @operator, TypeSerializer<T> serializer) =>
        Main(SimpleOperatorFactory.Of(@operator), serializer, serializer);

    /// <summary>Writes the description to the configuration of the task.</summary>
    public void WriteTo(Configuration configuration)
    {
        Dictionary<int, StreamConfig> chainedConfigs = [];
        for (int i = 1; i < _operators.Count; i++)
        {
            chainedConfigs.Add(i, _operators[i].CreateConfig(new Configuration()));
        }

        StreamConfig config = _operators[0].CreateConfig(configuration);
        config.SetChainStart();
        config.SetVertexNonChainedOutputs(_outputs);
        config.SetTransitiveChainedTaskConfigs(chainedConfigs);
    }

    /// <summary>Describes a whole task.</summary>
    /// <param name="inputs">For each input of the task, the input of the main operator to which its records go:
    /// 1 or 2.</param>
    public Configuration CreateTaskConfiguration(params int[] inputs)
    {
        var configuration = new Configuration();
        WriteTo(configuration);
        var streamConfig = new StreamConfig(configuration) { NumberOfNetworkInputs = inputs.Length };
        streamConfig.SetInPhysicalEdges(
        [
            .. inputs.Select((typeNumber, index) => new StreamEdge(
                new StreamNode(-index - 1, "source"),
                new StreamNode(0, "main"),
                typeNumber,
                new BroadcastPartitioner(),
                null)),
        ]);
        return configuration;
    }

    /// <summary>An operator of the chain, to which others can be added.</summary>
    /// <typeparam name="TOut">The output type of the operator.</typeparam>
    public sealed class Operator<TOut> : IOperatorNode
    {
        private readonly TestChain _chain;

        private readonly IStreamOperatorFactory<TOut>? _factory;

        private readonly TypeSerializer<TOut>? _outputSerializer;

        private readonly TypeSerializer[] _inputSerializers;

        private readonly int _chainIndex;

        private readonly int _nodeId;

        private readonly List<StreamEdge> _chainedOutputs = [];

        private readonly List<NonChainedOutput> _nonChainedOutputs = [];

        private readonly List<Action<StreamConfig>> _settings = [];

        internal Operator(
            TestChain chain,
            IStreamOperatorFactory<TOut>? factory,
            TypeSerializer<TOut>? outputSerializer,
            TypeSerializer[] inputSerializers,
            int chainIndex)
        {
            _chain = chain;
            _factory = factory;
            _outputSerializer = outputSerializer;
            _inputSerializers = inputSerializers;
            _chainIndex = chainIndex;
            _nodeId = chain._operators.Count;
            chain._operators.Add(this);
        }

        public OperatorID Id { get; init; } = new();

        public string Name => $"operator {_nodeId}";

        /// <summary>Changes the configuration of the operator.</summary>
        public Operator<TOut> With(Action<StreamConfig> setting)
        {
            _settings.Add(setting);
            return this;
        }

        /// <summary>Adds an operator that reads the main output of this one.</summary>
        public Operator<TNext> Chain<TNext>(
            IStreamOperatorFactory<TNext> factory,
            TypeSerializer<TNext> outputSerializer,
            OperatorID? operatorId = null) =>
            Chain(null, _outputSerializer!, factory, outputSerializer, operatorId);

        /// <summary>Adds an operator that reads the main output of this one.</summary>
        public Operator<TNext> Chain<TNext>(
            IStreamOperator<TNext> @operator,
            TypeSerializer<TNext> outputSerializer,
            OperatorID? operatorId = null) =>
            Chain(SimpleOperatorFactory.Of(@operator), outputSerializer, operatorId);

        /// <summary>Adds an operator that reads a side output of this one.</summary>
        public Operator<TNext> ChainSideOutput<TSide, TNext>(
            OutputTag<TSide> outputTag,
            IStreamOperator<TNext> @operator,
            TypeSerializer<TNext> outputSerializer) =>
            Chain(
                outputTag,
                CreateSerializer(outputTag),
                SimpleOperatorFactory.Of(@operator),
                outputSerializer);

        private Operator<TNext> Chain<TNext>(
            OutputTag? outputTag,
            TypeSerializer inputSerializer,
            IStreamOperatorFactory<TNext> factory,
            TypeSerializer<TNext> outputSerializer,
            OperatorID? operatorId = null)
        {
            var next = new Operator<TNext>(
                _chain, factory, outputSerializer, [inputSerializer], _chainIndex + 1)
            {
                Id = operatorId ?? new OperatorID(),
            };
            _chainedOutputs.Add(
                new StreamEdge(
                    new StreamNode(_nodeId, Name),
                    new StreamNode(next._nodeId, next.Name),
                    0,
                    new ForwardPartitioner(),
                    outputTag));
            return next;
        }

        /// <summary>Sends the main output of the operator to another task.</summary>
        /// <param name="supportsUnalignedCheckpoints">Whether barriers may overtake the records.</param>
        /// <param name="partitioner">Chooses who gets a record. By default, everyone does.</param>
        /// <param name="bufferTimeout">After how many milliseconds a buffer is sent that isn't full. By
        /// default, there is no thread that does this.</param>
        public Operator<TOut> Send(
            bool supportsUnalignedCheckpoints = true,
            StreamPartitioner? partitioner = null,
            long bufferTimeout = -1) =>
            Send(null, _outputSerializer, supportsUnalignedCheckpoints, partitioner, bufferTimeout);

        /// <summary>Sends a side output of the operator to another task.</summary>
        public Operator<TOut> SendSideOutput<TSide>(OutputTag<TSide> outputTag) =>
            With(config => config.SetTypeSerializerSideOut(outputTag, CreateSerializer(outputTag)))
                .Send(outputTag, CreateSerializer(outputTag), true, null, -1);

        private Operator<TOut> Send<T>(
            OutputTag? outputTag,
            TypeSerializer<T>? serializer,
            bool supportsUnalignedCheckpoints,
            StreamPartitioner? partitioner,
            long bufferTimeout)
        {
            var output = new NonChainedOutput(
                supportsUnalignedCheckpoints,
                _nodeId,
                1,
                1,
                bufferTimeout,
                false,
                new IntermediateDataSetID(),
                outputTag,
                partitioner ?? new BroadcastPartitioner(),
                ResultPartitionType.PipelinedBounded);
            _nonChainedOutputs.Add(output);
            _chain._outputs.Add(output);
            _chain._outputSerializers.Add(
                serializer is null ? null : new StreamElementSerializer<T>(serializer));
            return this;
        }

        private static TypeSerializer<TSide> CreateSerializer<TSide>(OutputTag<TSide> outputTag) =>
            outputTag.TypeInfo.CreateSerializer(new SerializerConfigImpl());

        StreamConfig IOperatorNode.CreateConfig(Configuration configuration)
        {
            var config = new StreamConfig(configuration)
            {
                VertexID = _nodeId,
                ChainIndex = _chainIndex,
                OperatorID = Id,
                OperatorName = Name,
                NumberOfOutputs = _nonChainedOutputs.Count,
                NumberOfNetworkInputs = _chainIndex == 0 ? _inputSerializers.Length : 0,
            };
            config.SetStreamOperatorFactory(_factory);
            config.SetupNetworkInputs(_inputSerializers);
            config.SetTypeSerializerOut(_outputSerializer);
            config.SetChainedOutputs(_chainedOutputs);
            config.SetOperatorNonChainedOutputs(_nonChainedOutputs);
            foreach (Action<StreamConfig> setting in _settings)
            {
                setting(config);
            }

            return config;
        }
    }
}
