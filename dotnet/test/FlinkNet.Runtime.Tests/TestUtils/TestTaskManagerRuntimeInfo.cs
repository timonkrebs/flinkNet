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

using FlinkNet.Runtime.TaskManager;

namespace FlinkNet.Tests.TestUtils;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>TaskManagerRuntimeInfo implementation for testing purposes.</summary>
/// <param name="configuration">The configuration of the TaskManager.</param>
public sealed class TestTaskManagerRuntimeInfo(Configuration? configuration = null) : ITaskManagerRuntimeInfo
{
    public Configuration Configuration { get; } = configuration ?? new Configuration();

    public IReadOnlyList<string> TmpDirectories { get; init; } = [System.IO.Path.GetTempPath()];

    /// <summary>Is called when a task asks whether to end the process.</summary>
    public Func<bool>? OnShouldExitProcessOnOutOfMemoryError { get; init; }

    /// <summary>never end the process in tests</summary>
    public bool ShouldExitProcessOnOutOfMemoryError => OnShouldExitProcessOnOutOfMemoryError?.Invoke() ?? false;

    public string TaskManagerExternalAddress { get; init; } = "127.0.0.1";

    public DirectoryInfo TmpWorkingDirectory { get; init; } =
        new(System.IO.Path.Combine(System.IO.Path.GetTempPath(), "tmp_" + Guid.NewGuid()));
}
