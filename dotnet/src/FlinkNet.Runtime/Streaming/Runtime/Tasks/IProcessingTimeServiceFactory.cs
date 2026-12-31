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

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>A factory for creating processing time services with a given <see cref="IMailboxExecutor"/>. The
/// factory is usually bound to a specific task.</summary>
[Internal]
public interface IProcessingTimeServiceFactory
{
    /// <summary>Creates a new processing time service with the mailbox executor. The mailbox executor is used
    /// to defer the callback of the timer registered with the <see cref="IProcessingTimeService"/> to mailbox
    /// for execution.</summary>
    IProcessingTimeService CreateProcessingTimeService(IMailboxExecutor mailboxExecutor);
}
