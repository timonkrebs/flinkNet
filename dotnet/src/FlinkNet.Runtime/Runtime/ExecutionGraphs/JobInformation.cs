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

using FlinkNet.Api.Common;
using FlinkNet.Configuration;
using FlinkNet.Runtime.JobGraphs;

namespace FlinkNet.Runtime.ExecutionGraphs;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Container class for job information which is stored in the <c>ExecutionGraph</c>.
///
/// <para>PORT NOTE: has the execution config itself, of which every task makes its own copy. Java's is
/// serialized, because it can contain classes of the user, for which the receiver needs a special class
/// loader. For the same reason, Java also has the paths of the JAR files here.</para>
/// </summary>
/// <param name="JobId">Id of the job.</param>
/// <param name="JobType">Type of the job.</param>
/// <param name="JobName">Job name.</param>
/// <param name="ExecutionConfig">How the job is executed.</param>
/// <param name="JobConfiguration">Configuration of the job, which is copied.</param>
public sealed record JobInformation(
    JobID JobId,
    JobType JobType,
    string JobName,
    ExecutionConfig ExecutionConfig,
    Configuration JobConfiguration)
{
    /// <summary>Configuration of the job. It can't be changed.</summary>
    public Configuration JobConfiguration { get; } = new UnmodifiableConfiguration(JobConfiguration);

    public override string ToString() => $"JobInformation for '{JobName}' ({JobId})";
}
