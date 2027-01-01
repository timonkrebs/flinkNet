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
using FlinkNet.Api.Common.Operators;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using IProcessingTimeService = FlinkNet.Streaming.Runtime.Tasks.IProcessingTimeService;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Helper class to construct operators. Wraps couple of internal parameters to simplify for users
/// construction of classes extending <see cref="AbstractStreamOperator{TOut}"/> and to allow for backward
/// compatible changes in the constructor of that class.
/// </summary>
/// <param name="containingTask">The task that runs the operator.</param>
/// <param name="config">The configuration of the operator.</param>
/// <param name="output">Where the operator sends its results.</param>
/// <param name="processingTimeServiceFactory">Creates the service for processing time when it is needed for
/// the first time.</param>
/// <param name="operatorEventDispatcher">Passes events between the operator and its coordinator.</param>
/// <param name="mailboxExecutor">Runs actions in the thread of the task.</param>
/// <typeparam name="TOut">The output type of an operator that will be constructed using
/// <see cref="StreamOperatorParameters{TOut}"/>.</typeparam>
[Experimental]
public class StreamOperatorParameters<TOut>(
    StreamTask containingTask,
    StreamConfig config,
    IOutput<StreamRecord<TOut>> output,
    Func<IProcessingTimeService> processingTimeServiceFactory,
    IOperatorEventDispatcher operatorEventDispatcher,
    IMailboxExecutor mailboxExecutor)
{
    /// <summary>The service for processing time, lazily created, but cached so that we don't create more than
    /// one.</summary>
    private IProcessingTimeService? _processingTimeService;

    public StreamTask ContainingTask { get; } = containingTask;

    public StreamConfig StreamConfig { get; } = config;

    public IOutput<StreamRecord<TOut>> Output { get; } = output;

    public IProcessingTimeService ProcessingTimeService =>
        _processingTimeService ??= processingTimeServiceFactory();

    public IOperatorEventDispatcher OperatorEventDispatcher { get; } = operatorEventDispatcher;

    public IMailboxExecutor MailboxExecutor { get; } = mailboxExecutor;
}
