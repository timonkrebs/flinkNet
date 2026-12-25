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

namespace FlinkNet.Core.Fs;

/// <summary>
/// This class allows to register instances of <see cref="IDisposable"/>, which are all closed if this
/// registry is closed.
///
/// <para>Registering to an already closed registry will throw an exception and close the provided
/// object.</para>
///
/// <para>All methods in this class are thread-safe.</para>
///
/// <para>This class closes all registered objects in the reverse registration order.</para>
/// </summary>
[Internal]
public interface ICloseableRegistry : IDisposable
{
    /// <summary>No-op implementation of <see cref="ICloseableRegistry"/>.</summary>
    static ICloseableRegistry NoOp { get; } = new NoOpCloseableRegistry();

    /// <summary>Whether this registry was closed.</summary>
    bool IsClosed { get; }

    /// <summary>
    /// Registers an object with the registry. In case the registry is already closed, this method throws
    /// an exception and closes the passed object.
    /// </summary>
    /// <param name="closeable">Object to register. Null has no effect.</param>
    /// <exception cref="IOException">when the registry was closed before.</exception>
    void RegisterCloseable(IDisposable? closeable);

    /// <summary>
    /// Same as <see cref="RegisterCloseable"/> but allows to unregister the passed object by closing the
    /// returned one.
    /// </summary>
    /// <param name="closeable">Object to register.</param>
    /// <returns>another object that unregisters the passed one.</returns>
    /// <exception cref="IOException">when the registry was closed before.</exception>
    IDisposable RegisterCloseableTemporarily(IDisposable? closeable)
    {
        RegisterCloseable(closeable);
        return new TemporaryRegistration(this, closeable);
    }

    /// <summary>
    /// Removes an object from the registry.
    /// </summary>
    /// <param name="closeable">instance to remove from the registry.</param>
    /// <returns>true if the object was previously registered and became unregistered through this
    /// call.</returns>
    bool UnregisterCloseable(IDisposable? closeable);

    /// <summary>Unregisters an object when it is disposed.</summary>
    internal sealed class TemporaryRegistration(ICloseableRegistry registry, IDisposable? closeable)
        : IDisposable
    {
        public void Dispose() => registry.UnregisterCloseable(closeable);
    }

    private sealed class NoOpCloseableRegistry : ICloseableRegistry
    {
        public bool IsClosed => false;

        public void RegisterCloseable(IDisposable? closeable)
        {
        }

        public bool UnregisterCloseable(IDisposable? closeable) => false;

        public void Dispose()
        {
        }
    }
}
