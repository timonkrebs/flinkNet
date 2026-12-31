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

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>Context on the <c>StreamTask</c> for figuring out whether it has been cancelled.</summary>
[Internal]
public interface IStreamTaskCancellationContext
{
    /// <summary>Find out whether the <c>StreamTask</c> this context belongs to has been cancelled.</summary>
    bool IsCancelled { get; }

    /// <summary>Factory for a context for which <see cref="IsCancelled"/> is always false.</summary>
    static IStreamTaskCancellationContext AlwaysRunning() => AlwaysRunningContext.Instance;

    private sealed class AlwaysRunningContext : IStreamTaskCancellationContext
    {
        public static readonly AlwaysRunningContext Instance = new();

        public bool IsCancelled => false;
    }
}
