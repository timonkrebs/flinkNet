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

using FlinkNet.Api.Common.Operators;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using IProcessingTimeService = FlinkNet.Streaming.Runtime.Tasks.IProcessingTimeService;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>A utility to instantiate new operators with a given factory.</summary>
public static class StreamOperatorFactoryUtil
{
    /// <summary>Creates a new operator using a factory and makes sure that all special factory traits are
    /// properly handled.</summary>
    /// <param name="operatorFactory">the operator factory.</param>
    /// <param name="containingTask">the containing task.</param>
    /// <param name="configuration">the configuration of the operator.</param>
    /// <param name="output">the output of the operator.</param>
    /// <param name="operatorEventDispatcher">the operator event dispatcher for communication between operator
    /// and coordinators.</param>
    /// <returns>a newly created and configured operator, and the service for processing time that it can
    /// access, if the factory has got one.</returns>
    public static (IStreamOperator<TOut> Operator, IProcessingTimeService? ProcessingTimeService)
        CreateOperator<TOut>(
            IStreamOperatorFactory<TOut> operatorFactory,
            StreamTask containingTask,
            StreamConfig configuration,
            IOutput<StreamRecord<TOut>> output,
            IOperatorEventDispatcher operatorEventDispatcher)
    {
        IMailboxExecutor mailboxExecutor =
            containingTask.MailboxExecutorFactory.CreateExecutor(configuration.ChainIndex);

        Func<IProcessingTimeService> processingTimeServiceFactory = () =>
            containingTask.ProcessingTimeServiceFactory.CreateProcessingTimeService(mailboxExecutor);

        IProcessingTimeService? processingTimeService = null;
        if (operatorFactory is IProcessingTimeServiceAware processingTimeServiceAware)
        {
            processingTimeService = processingTimeServiceFactory();
            processingTimeServiceAware.SetProcessingTimeService(processingTimeService);
        }

        IStreamOperator<TOut> @operator = operatorFactory.CreateStreamOperator(
            new StreamOperatorParameters<TOut>(
                containingTask,
                configuration,
                output,
                processingTimeService is null ? processingTimeServiceFactory : () => processingTimeService,
                operatorEventDispatcher,
                mailboxExecutor));
        (@operator as IYieldingOperator<TOut>)?.SetMailboxExecutor(mailboxExecutor);
        return (@operator, processingTimeService);
    }
}
