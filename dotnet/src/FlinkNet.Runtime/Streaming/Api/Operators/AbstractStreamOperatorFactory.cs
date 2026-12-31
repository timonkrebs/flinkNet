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
using FlinkNet.Streaming.Runtime.Tasks;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Base class for all stream operator factories. It implements some common methods and the
/// <see cref="IProcessingTimeServiceAware"/> interface which enables stream operators to access
/// <see cref="IProcessingTimeService"/>.
///
/// <para>PORT NOTE: Java's factories can also get the mailbox executor, by implementing the deprecated
/// <c>YieldingOperatorFactory</c>. The port only offers it in the parameters of
/// <see cref="CreateStreamOperator"/>.</para>
/// </summary>
/// <typeparam name="TOut">The output type of the operator</typeparam>
[Experimental]
public abstract class AbstractStreamOperatorFactory<TOut>
    : IStreamOperatorFactory<TOut>, IProcessingTimeServiceAware
{
    public virtual ChainingStrategy ChainingStrategy { get; set; } =
        ChainingStrategies.DefaultChainingStrategy;

    /// <summary>The service that <see cref="SetProcessingTimeService"/> has set.</summary>
    [field: NonSerialized]
    protected IProcessingTimeService? ProcessingTimeService { get; private set; }

    public virtual void SetProcessingTimeService(IProcessingTimeService processingTimeService) =>
        ProcessingTimeService = processingTimeService;

    public abstract IStreamOperator<TOut> CreateStreamOperator(StreamOperatorParameters<TOut> parameters);

    public abstract Type StreamOperatorClass { get; }

    public virtual bool IsStreamSource => false;

    public virtual bool IsLegacySource => false;

    public virtual bool IsOutputTypeConfigurable => false;

    public virtual void SetOutputType(TypeInformation<TOut> type, ExecutionConfig executionConfig)
    {
    }

    public virtual bool IsInputTypeConfigurable => false;

    public virtual void SetInputType(TypeInformation type, ExecutionConfig executionConfig)
    {
    }

    [Experimental]
    public virtual OperatorAttributes OperatorAttributes => new OperatorAttributesBuilder().Build();
}
