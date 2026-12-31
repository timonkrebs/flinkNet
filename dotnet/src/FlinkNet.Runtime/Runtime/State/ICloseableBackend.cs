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

using FlinkNet.Core.Fs;

namespace FlinkNet.Runtime.State;

/// <summary>
/// The state backend of one operator, which another thread can stop.
///
/// <para>PORT NOTE: Java's backends are both <c>Closeable</c> and <c>Disposable</c>. Only the thread that
/// uses a backend can dispose it.</para>
/// </summary>
public interface ICloseableBackend : IDisposable
{
    /// <summary>Closes the open streams of all snapshots that are still running. Another thread can call this
    /// method.</summary>
    void Close();
}

/// <summary>Lets a <see cref="CloseableRegistry"/> close backends without disposing them.</summary>
internal static class CloseableBackendRegistration
{
    /// <summary>Registers a backend, so that it is closed together with the registry.</summary>
    /// <exception cref="IOException">If the registry is already closed. The backend is closed
    /// then.</exception>
    public static void RegisterBackend(this CloseableRegistry registry, ICloseableBackend backend) =>
        registry.RegisterCloseable(new Registration(backend));

    /// <summary>Removes a backend from the registry.</summary>
    /// <returns>true if it was still registered.</returns>
    public static bool UnregisterBackend(this CloseableRegistry registry, ICloseableBackend? backend) =>
        backend is not null && registry.UnregisterCloseable(new Registration(backend));

    /// <summary>Is equal to another registration of the same backend.</summary>
    private sealed record Registration(ICloseableBackend Backend) : IDisposable
    {
        public void Dispose() => Backend.Close();
    }
}
