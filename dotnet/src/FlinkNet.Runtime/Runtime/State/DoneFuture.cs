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

using FlinkNet.Runtime.Concurrent;

namespace FlinkNet.Runtime.State;

/// <summary>A <see cref="IRunnableFuture{T}"/> that is always done and will just yield the object that was
/// given at creation time.</summary>
/// <typeparam name="T">The type of object in this future.</typeparam>
/// <param name="payload">The object to be yielded.</param>
public sealed class DoneFuture<T>(T payload) : IRunnableFuture<T>
{
    /// <inheritdoc/>
    public Task<T> Task { get; } = System.Threading.Tasks.Task.FromResult(payload);

    /// <inheritdoc/>
    public void Run()
    {
    }

    /// <inheritdoc/>
    public bool Cancel() => false;
}
