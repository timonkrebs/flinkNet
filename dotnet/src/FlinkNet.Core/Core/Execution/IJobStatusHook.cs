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
/// Hooks on job status changing. Triggered at the initial (<see cref="JobStatus.Created"/>) and final state
/// (<see cref="JobStatus.Finished"/>, <see cref="JobStatus.Canceled"/> or <see cref="JobStatus.Failed"/>) of
/// the job.
///
/// <para>Usage examples:</para>
///
/// <code>
/// StreamGraph streamGraph = env.GetStreamGraph();
/// streamGraph.RegisterJobStatusHook(myJobStatusHook);
/// streamGraph.SetJobName("my_flink");
/// env.Execute(streamGraph);
/// </code>
/// </summary>
[Internal]
public interface IJobStatusHook
{
    /// <summary>When Job becomes <see cref="JobStatus.Created"/> status, it would only be called one
    /// time.</summary>
    void OnCreated(JobID jobId);

    /// <summary>When job finished successfully.</summary>
    void OnFinished(JobID jobId);

    /// <summary>When job failed finally.</summary>
    void OnFailed(JobID jobId, Exception exception);

    /// <summary>When job get canceled by users.</summary>
    void OnCanceled(JobID jobId);
}
