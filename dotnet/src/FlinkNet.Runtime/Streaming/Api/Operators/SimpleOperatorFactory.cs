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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Annotations;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.TypeUtils;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>The static methods of Java's <c>SimpleOperatorFactory</c>.</summary>
[Internal]
public static class SimpleOperatorFactory
{
    /// <summary>
    /// Create a SimpleOperatorFactory from existed StreamOperator.
    ///
    /// <para>PORT NOTE: the factory offers the function of every operator that is an
    /// <see cref="IUserFunctionProvider{TFunction}"/>. In Java, it has to be an
    /// <c>AbstractUdfStreamOperator</c>.</para>
    /// </summary>
    [return: NotNullIfNotNull(nameof(@operator))]
    public static SimpleOperatorFactory<TOut>? Of<TOut>(IStreamOperator<TOut>? @operator) =>
        @operator switch
        {
            null => null,
            IUserFunctionProvider<IFunction> functionProvider =>
                new SimpleUdfStreamOperatorFactory<TOut>(@operator, functionProvider),
            _ => new SimpleOperatorFactory<TOut>(@operator),
        };
}

/// <summary>Simple factory which just wrap existed <see cref="IStreamOperator{TOut}"/>.</summary>
/// <typeparam name="TOut">The output type of the operator</typeparam>
[Internal]
public class SimpleOperatorFactory<TOut> : AbstractStreamOperatorFactory<TOut>
{
    protected internal SimpleOperatorFactory(IStreamOperator<TOut> @operator)
    {
        ArgumentNullException.ThrowIfNull(@operator);
        Operator = @operator;
    }

    public IStreamOperator<TOut> Operator { get; }

    public override IStreamOperator<TOut> CreateStreamOperator(StreamOperatorParameters<TOut> parameters)
    {
        if (Operator is AbstractStreamOperator<TOut> abstractOperator)
        {
            abstractOperator.ProcessingTimeService = parameters.ProcessingTimeService;
            abstractOperator.Setup(parameters.ContainingTask, parameters.StreamConfig, parameters.Output);
        }

        return Operator;
    }

    public override bool IsOutputTypeConfigurable => Operator is IOutputTypeConfigurable<TOut>;

    public override void SetOutputType(TypeInformation<TOut> type, ExecutionConfig executionConfig) =>
        ((IOutputTypeConfigurable<TOut>)Operator).SetOutputType(type, executionConfig);

    public override bool IsInputTypeConfigurable => Operator is IInputTypeConfigurable;

    public override void SetInputType(TypeInformation type, ExecutionConfig executionConfig) =>
        ((IInputTypeConfigurable)Operator).SetInputType(type, executionConfig);

    public override Type StreamOperatorClass => Operator.GetType();

    public override OperatorAttributes OperatorAttributes => Operator.OperatorAttributes;
}
