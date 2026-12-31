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

using FlinkNet.Configuration;

namespace FlinkNet.Runtime.TaskManager;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Interface to access information about the TaskManager.</summary>
public interface ITaskManagerRuntimeInfo
{
    /// <summary>The configuration that the TaskManager was started with.</summary>
    Configuration Configuration { get; }

    /// <summary>The list of temporary file directories.</summary>
    IReadOnlyList<string> TmpDirectories { get; }

    /// <summary>Whether the TaskManager should exit the process when a task throws an
    /// <see cref="OutOfMemoryException"/>.</summary>
    bool ShouldExitProcessOnOutOfMemoryError { get; }

    /// <summary>The external address of the TaskManager.</summary>
    string TaskManagerExternalAddress { get; }

    /// <summary>The bind address of the TaskManager, or null if none is configured.</summary>
    string? TaskManagerBindAddress => Configuration.Get(TaskManagerOptions.BindHost);

    /// <summary>The temporary working directory of the TaskManager.</summary>
    DirectoryInfo TmpWorkingDirectory { get; }
}
