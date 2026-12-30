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

using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Mock <see cref="IBufferListener"/> for testing.</summary>
/// <param name="onBufferAvailable">decides whether to accept a buffer; by default, it does not</param>
/// <param name="onBufferDestroyed">called when the pool is destroyed</param>
public sealed class TestingBufferListener(
    Func<IBuffer, bool>? onBufferAvailable = null, Action? onBufferDestroyed = null) : IBufferListener
{
    public bool NotifyBufferAvailable(IBuffer buffer) => onBufferAvailable?.Invoke(buffer) ?? false;

    public void NotifyBufferDestroyed() => onBufferDestroyed?.Invoke();
}
