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
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.TypeInfo;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// A factory to create an <see cref="IStreamOperator"/>.
///
/// <para>PORT NOTE: stands in for Java's <c>StreamOperatorFactory&lt;?&gt;</c>. A factory has to implement
/// <see cref="IStreamOperatorFactory{TOut}"/>.</para>
/// </summary>
[PublicEvolving]
public interface IStreamOperatorFactory
{
    /// <summary>The chaining strategy of operator factory.</summary>
    ChainingStrategy ChainingStrategy { get; set; }

    /// <summary>Is this factory for an operator that is a source.</summary>
    bool IsStreamSource => false;

    bool IsLegacySource => false;

    /// <summary>If the stream operator need access to the output type information at <c>StreamGraph</c>
    /// generation. This can be useful for cases where the output type is specified by the returns method and,
    /// thus, after the stream operator has been created.</summary>
    bool IsOutputTypeConfigurable => false;

    /// <summary>If the stream operator need to be configured with the data type they will operate
    /// on.</summary>
    bool IsInputTypeConfigurable => false;

    /// <summary>Is called when the <c>StreamGraph</c> is generated.</summary>
    /// <param name="type">The data type of the input.</param>
    /// <param name="executionConfig">The execution config for this parallel execution.</param>
    void SetInputType(TypeInformation type, ExecutionConfig executionConfig)
    {
    }

    /// <summary>The runtime class of the stream operator.</summary>
    Type StreamOperatorClass { get; }

    /// <summary>The OperatorAttributes of the operator. OperatorAttributes can inform the frame to optimize
    /// the job performance.</summary>
    [Experimental]
    OperatorAttributes OperatorAttributes => new OperatorAttributesBuilder().Build();

    /// <summary>Calls a visitor with the output type of the operator, which the caller does not
    /// know.</summary>
    internal TResult Accept<TResult>(IStreamOperatorFactoryVisitor<TResult> visitor);
}

/// <summary>A factory to create an <see cref="IStreamOperator{TOut}"/>.</summary>
/// <typeparam name="TOut">The output type of the operator</typeparam>
[PublicEvolving]
public interface IStreamOperatorFactory<TOut> : IStreamOperatorFactory
{
    /// <summary>Create the operator. Sets access to the context and the output.</summary>
    IStreamOperator<TOut> CreateStreamOperator(StreamOperatorParameters<TOut> parameters);

    /// <summary>Is called when the <c>StreamGraph</c> is generated. The method is called with the output
    /// <see cref="TypeInformation{T}"/> which is also used for the output serializer of the
    /// task.</summary>
    /// <param name="type">Output type information of the task</param>
    /// <param name="executionConfig">Execution configuration</param>
    void SetOutputType(TypeInformation<TOut> type, ExecutionConfig executionConfig)
    {
    }

    TResult IStreamOperatorFactory.Accept<TResult>(IStreamOperatorFactoryVisitor<TResult> visitor) =>
        visitor.Visit(this);
}

/// <summary>Does something that depends on the output type of an operator, which is only known at run time,
/// see <see cref="IStreamOperatorFactory.Accept{TResult}"/>.</summary>
/// <typeparam name="TResult">The type of the result.</typeparam>
internal interface IStreamOperatorFactoryVisitor<out TResult>
{
    /// <typeparam name="TOut">The output type of the operator.</typeparam>
    TResult Visit<TOut>(IStreamOperatorFactory<TOut> factory);
}
