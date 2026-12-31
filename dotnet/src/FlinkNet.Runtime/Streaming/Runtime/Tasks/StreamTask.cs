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
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Execution;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;

namespace FlinkNet.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Base class for all streaming tasks. A task is the unit of local processing that is deployed and executed
/// by the TaskManagers. Each task runs one or more operators which form the operator chain of the task.
///
/// <para>PORT NOTE: stands in for Java's <c>StreamTask&lt;?, ?&gt;</c>. So far, it only has what operators
/// need from their task. The execution follows with the tasks.</para>
/// </summary>
/// <param name="environment">The environment of the task.</param>
[Internal]
public abstract class StreamTask(IEnvironment environment) : IContainingTaskDetails
{
    public IEnvironment Environment { get; } = environment;

    /// <summary>The configuration of this streaming task.</summary>
    public StreamConfig Configuration { get; } = new(environment.TaskConfiguration);

    public ExecutionConfig ExecutionConfig => Environment.ExecutionConfig;

    public Configuration JobConfiguration => Environment.JobConfiguration;

    public int IndexInSubtaskGroup => Environment.TaskInfo.IndexOfThisSubtask;

    /// <summary>Everything that has to be closed when the task is cancelled.</summary>
    public CloseableRegistry Cancelables { get; } = new();

    /// <summary>Creates the executors whose actions run in the thread of the task.</summary>
    public abstract IMailboxExecutorFactory MailboxExecutorFactory { get; }

    /// <summary>Creates the services whose timers fire in the thread of the task.</summary>
    public abstract IProcessingTimeServiceFactory ProcessingTimeServiceFactory { get; }
}
