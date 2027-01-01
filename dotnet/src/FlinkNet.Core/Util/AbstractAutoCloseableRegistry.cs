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
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Util;

/// <summary>
/// This is the abstract base class for registries that allow to register instances of
/// <see cref="IDisposable"/>, which are all closed if this registry is closed.
///
/// <para>Registering to an already closed registry will throw an exception and close the provided
/// object.</para>
///
/// <para>All methods in this class are thread-safe.</para>
///
/// <para>PORT NOTE: Java passes the map of the registered objects to its subclasses. Here, they only
/// choose which object is registered.</para>
/// </summary>
/// <typeparam name="TCloseable">Type of the objects this registers</typeparam>
[Internal]
public abstract class AbstractAutoCloseableRegistry<TCloseable> : IDisposable
    where TCloseable : class, IDisposable
{
    /// <summary>Guards the state of this registry.</summary>
    private readonly object _lock = new();

    /// <summary>The registered objects and their places in the order of the registrations.</summary>
    private readonly Dictionary<IDisposable, long> _registered;

    private long _nextPlace;

    private bool _isClosed;

    /// <param name="comparer">Tells whether an object is already registered.</param>
    protected AbstractAutoCloseableRegistry(IEqualityComparer<IDisposable> comparer) =>
        _registered = new Dictionary<IDisposable, long>(comparer);

    /// <summary>
    /// Registers an object with the registry. In case the registry is already closed, this method throws
    /// an exception and closes the passed object.
    /// </summary>
    /// <param name="closeable">Object to register. Null has no effect.</param>
    /// <exception cref="IOException">when the registry was closed before.</exception>
    public void RegisterCloseable(TCloseable? closeable)
    {
        if (closeable is null)
        {
            return;
        }

        using (Synchronized.On(_lock))
        {
            if (!_isClosed)
            {
                if (GetRegistered(closeable) is { } registered && _registered.TryAdd(registered, _nextPlace))
                {
                    _nextPlace++;
                }
                return;
            }
        }

        IOUtils.CloseQuietly(closeable);
        throw new IOException(
            "Cannot register Closeable, registry is already closed. Closing argument.");
    }

    /// <summary>
    /// Removes an object from the registry.
    /// </summary>
    /// <param name="closeable">instance to remove from the registry.</param>
    /// <returns>true if the object was previously registered and became unregistered through this
    /// call.</returns>
    public bool UnregisterCloseable(TCloseable? closeable) =>
        closeable is not null
        && GetRegistered(closeable) is { } registered
        && RemoveCloseableInternal(registered);

    /// <summary>Closes the registry and everything that is still registered. The second call has no
    /// effect.</summary>
    public void Dispose()
    {
        IDisposable[] toClose;
        using (Synchronized.On(_lock))
        {
            if (_isClosed)
            {
                return;
            }

            _isClosed = true;
            toClose = _registered.OrderBy(entry => entry.Value).Select(entry => entry.Key).ToArray();
            _registered.Clear();
        }

        // without the lock, since closing can take a while
        DoClose(toClose);
    }

    public bool IsClosed
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _isClosed;
            }
        }
    }

    [VisibleForTesting]
    public int NumberOfRegisteredCloseables
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _registered.Count;
            }
        }
    }

    /// <param name="registered">What <see cref="GetRegistered"/> returns for the object.</param>
    [VisibleForTesting]
    public bool IsCloseableRegistered(IDisposable registered)
    {
        using (Synchronized.On(_lock))
        {
            return _registered.ContainsKey(registered);
        }
    }

    /// <summary>Returns what is registered for an object, and closed by this registry: the object itself, or
    /// something that it wraps. Null means that there is nothing to register. This should not take long,
    /// since the registry is locked meanwhile.</summary>
    protected virtual IDisposable? GetRegistered(TCloseable closeable) => closeable;

    /// <summary>Closes the objects that were still registered when this registry was closed.</summary>
    /// <param name="toClose">The objects in the order of their registration.</param>
    protected abstract void DoClose(IReadOnlyList<IDisposable> toClose);

    /// <summary>Removes an object that <see cref="GetRegistered"/> has returned.</summary>
    /// <returns>true if it was still registered.</returns>
    protected bool RemoveCloseableInternal(IDisposable registered)
    {
        using (Synchronized.On(_lock))
        {
            return _registered.Remove(registered);
        }
    }
}
