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
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.TestUtils;
using IProcessingTimeService = FlinkNet.Streaming.Runtime.Tasks.IProcessingTimeService;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>Stream task which mostly has setters and getters.</summary>
/// <param name="environment">The environment of the task.</param>
/// <param name="processingTimeService">Runs the timers of the operators.</param>
public sealed class MockStreamTask(TestEnvironment environment, IProcessingTimeService processingTimeService)
    : StreamTask(environment, null, null, null)
{
    /// <summary>The mails of the task, which have to be executed by the test.</summary>
    public TestMailbox Mailbox { get; } = new();

    public override IMailboxExecutorFactory MailboxExecutorFactory => new SingleMailbox(Mailbox);

    public override IProcessingTimeServiceFactory ProcessingTimeServiceFactory =>
        new SingleService(processingTimeService);

    protected override void Init()
    {
    }

    private protected override OperatorChain CreateOperatorChain(
        IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriter) =>
        throw new NotSupportedException("The mock doesn't run operators.");

    private sealed class SingleMailbox(TestMailbox mailbox) : IMailboxExecutorFactory
    {
        public IMailboxExecutor CreateExecutor(int priority) => mailbox;
    }

    private sealed class SingleService(IProcessingTimeService processingTimeService)
        : IProcessingTimeServiceFactory
    {
        public IProcessingTimeService CreateProcessingTimeService(IMailboxExecutor mailboxExecutor) =>
            processingTimeService;
    }
}
