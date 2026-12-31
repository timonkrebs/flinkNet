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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Not in Java: tests for how operators are created by their factories.</summary>
public class StreamOperatorFactoryTest
{
    private readonly TestProcessingTimeService _processingTimeService = new();

    private readonly OperatorEventDispatcherImpl _operatorEventDispatcher =
        new(new RecordingTaskOperatorEventGateway());

    /// <summary>A factory can use the service for processing time before it creates the operator.</summary>
    [Fact]
    public void TestFactoryGetsTheProcessingTimeService()
    {
        var factory = new RecordingFactory();

        (IStreamOperator<int> @operator, IProcessingTimeService? service) = Create(factory);

        Assert.Same(_processingTimeService, service);
        Assert.Same(_processingTimeService, factory.ServiceOfFactory);
        Assert.Same(_processingTimeService, factory.ServiceOfParameters);
        Assert.Same(
            _processingTimeService, Assert.IsType<ConfigurableOperator>(@operator).ProcessingTimeService);
        Assert.Same(_operatorEventDispatcher, factory.EventDispatcherOfParameters);
    }

    [Fact]
    public void TestFactoryWithoutProcessingTimeService()
    {
        (IStreamOperator<int> @operator, IProcessingTimeService? service) = Create(new MinimalFactory());

        Assert.Null(service);
        Assert.Same(
            _processingTimeService, Assert.IsType<ConfigurableOperator>(@operator).ProcessingTimeService);
    }

    [Fact]
    public void TestSimpleFactoryForwardsTypes()
    {
        var @operator = new ConfigurableOperator(null);
        SimpleOperatorFactory<int> factory = SimpleOperatorFactory.Of(@operator);
        Assert.True(factory.IsInputTypeConfigurable);
        Assert.True(factory.IsOutputTypeConfigurable);

        factory.SetInputType(BasicTypeInfo.StringTypeInfo, new ExecutionConfig());
        factory.SetOutputType(BasicTypeInfo.IntTypeInfo, new ExecutionConfig());

        Assert.Same(BasicTypeInfo.StringTypeInfo, @operator.InputType);
        Assert.Same(BasicTypeInfo.IntTypeInfo, @operator.OutputType);
    }

    [Fact]
    public void TestSimpleFactoryOfOperatorWithoutTypes()
    {
        SimpleOperatorFactory<int> factory = SimpleOperatorFactory.Of(new PlainOperator());

        Assert.False(factory.IsInputTypeConfigurable);
        Assert.False(factory.IsOutputTypeConfigurable);
        Assert.Equal(typeof(PlainOperator), factory.StreamOperatorClass);
    }

    private (IStreamOperator<int> Operator, IProcessingTimeService? ProcessingTimeService) Create(
        IStreamOperatorFactory<int> factory)
    {
        var environment = new TestEnvironment();
        return StreamOperatorFactoryUtil.CreateOperator(
            factory,
            new MockStreamTask(environment, _processingTimeService),
            new StreamConfig(environment.TaskConfiguration) { OperatorID = new() },
            new RecordingOutput<int>(),
            _operatorEventDispatcher);
    }

    private sealed class RecordingFactory : AbstractStreamOperatorFactory<int>
    {
        public IProcessingTimeService? ServiceOfFactory { get; private set; }

        public IProcessingTimeService? ServiceOfParameters { get; private set; }

        public IOperatorEventDispatcher? EventDispatcherOfParameters { get; private set; }

        public override Type StreamOperatorClass => typeof(ConfigurableOperator);

        public override IStreamOperator<int> CreateStreamOperator(StreamOperatorParameters<int> parameters)
        {
            ServiceOfFactory = ProcessingTimeService;
            ServiceOfParameters = parameters.ProcessingTimeService;
            EventDispatcherOfParameters = parameters.OperatorEventDispatcher;
            return new ConfigurableOperator(parameters);
        }
    }

    /// <summary>A factory that doesn't derive from the abstract class.</summary>
    private sealed class MinimalFactory : IStreamOperatorFactory<int>
    {
        public ChainingStrategy ChainingStrategy { get; set; }

        public Type StreamOperatorClass => typeof(ConfigurableOperator);

        public IStreamOperator<int> CreateStreamOperator(StreamOperatorParameters<int> parameters) =>
            new ConfigurableOperator(parameters);
    }

    private sealed class ConfigurableOperator(StreamOperatorParameters<int>? parameters)
        : AbstractStreamOperator<int>(parameters), IInputTypeConfigurable, IOutputTypeConfigurable<int>
    {
        public TypeInformation? InputType { get; private set; }

        public TypeInformation<int>? OutputType { get; private set; }

        public void SetInputType(TypeInformation type, ExecutionConfig executionConfig) => InputType = type;

        public void SetOutputType(TypeInformation<int> outTypeInfo, ExecutionConfig executionConfig) =>
            OutputType = outTypeInfo;
    }

    private sealed class PlainOperator : AbstractStreamOperator<int>;
}
