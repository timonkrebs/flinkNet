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

namespace FlinkNet.Core.Execution;

/// <summary>Default implementation for <see cref="IJobExecutionStatusEvent"/>.</summary>
[Internal]
public class DefaultJobExecutionStatusEvent(
    JobID jobId, string jobName, JobStatus oldStatus, JobStatus newStatus, Exception? cause)
    : IJobExecutionStatusEvent
{
    public JobStatus OldStatus { get; } = oldStatus;

    public JobStatus NewStatus { get; } = newStatus;

    public Exception? Exception { get; } = cause;

    public JobID JobId { get; } = jobId;

    public string JobName { get; } = jobName;
}
