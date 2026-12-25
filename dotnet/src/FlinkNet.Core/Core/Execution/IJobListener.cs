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

/// <summary>
/// A listener that is notified on specific job status changed, which should be firstly registered by
/// <c>RegisterJobListener</c> of execution environments.
///
/// <para>It is highly recommended NOT to perform any blocking operation inside the callbacks. If you block
/// the thread the invoker of environment execute methods is possibly blocked.</para>
/// </summary>
[PublicEvolving]
public interface IJobListener
{
    /// <summary>
    /// Callback on job submission. This is called when <c>Execute()</c> or <c>ExecuteAsync()</c> is called.
    ///
    /// <para>Exactly one of the passed parameters is null, respectively for failure or success.</para>
    /// </summary>
    /// <param name="jobClient">a <see cref="IJobClient"/> for the submitted Flink job</param>
    /// <param name="exception">the cause if submission failed</param>
    void OnJobSubmitted(IJobClient? jobClient, Exception? exception);

    /// <summary>
    /// Callback on job execution finished, successfully or unsuccessfully. It is only called back when you
    /// call <c>Execute()</c> instead of <c>ExecuteAsync()</c> methods of execution environments.
    ///
    /// <para>Exactly one of the passed parameters is null, respectively for failure or success.</para>
    /// </summary>
    void OnJobExecuted(JobExecutionResult? jobExecutionResult, Exception? exception);
}
