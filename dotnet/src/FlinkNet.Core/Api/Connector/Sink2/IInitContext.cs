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

namespace FlinkNet.Api.Connector.Sink2;

/// <summary>Common interface which exposes runtime info for creating <see cref="ISinkWriter{TInput}"/> and
/// <see cref="ICommitter{TCommittable}"/> objects.</summary>
[Internal]
public interface IInitContext
{
    /// <summary>The first checkpoint ID when an application is started and not recovered from a previously
    /// taken checkpoint or savepoint.</summary>
    const long InitialCheckpointId = 1;

    /// <summary>The ID of the restored checkpoint, if state was restored from the snapshot of a previous
    /// execution, else null.</summary>
    long? RestoredCheckpointId { get; }

    /// <summary>Gets the meta information of the current job.</summary>
    [PublicEvolving]
    IJobInfo GetJobInfo();

    /// <summary>Gets the meta information of the current task.</summary>
    [PublicEvolving]
    ITaskInfo GetTaskInfo();
}
