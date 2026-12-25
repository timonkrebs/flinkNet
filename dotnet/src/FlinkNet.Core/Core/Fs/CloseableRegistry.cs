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
using FlinkNet.Util;

namespace FlinkNet.Core.Fs;

/// <summary><see cref="ICloseableRegistry"/> implementation.</summary>
[Internal]
public class CloseableRegistry : AbstractAutoCloseableRegistry<IDisposable>, ICloseableRegistry
{
    public CloseableRegistry()
        : base(EqualityComparer<IDisposable>.Default)
    {
    }

    /// <inheritdoc/>
    public IDisposable RegisterCloseableTemporarily(IDisposable? closeable)
    {
        RegisterCloseable(closeable);
        return new ICloseableRegistry.TemporaryRegistration(this, closeable);
    }

    /// <summary>
    /// Unregisters all given objects from this registry and closes those that were actually registered.
    /// The exceptions that happen during closing are thrown when all objects have been processed.
    ///
    /// <para>PORT NOTE: Java stops at the first exception that is not an <see cref="IOException"/>, and
    /// leaves the remaining objects open.</para>
    /// </summary>
    /// <param name="toUnregisterAndClose">objects to unregister and close.</param>
    /// <exception cref="AggregateException">if closing several objects fails. If it is only one, its
    /// exception is thrown as it is.</exception>
    public void UnregisterAndCloseAll(params IDisposable?[] toUnregisterAndClose) =>
        IOUtils.CloseAll(toUnregisterAndClose.Where(UnregisterCloseable));

    /// <summary>This implementation doesn't imply any exception during closing due to backward
    /// compatibility.</summary>
    protected override void DoClose(IReadOnlyList<IDisposable> toClose) =>
        IOUtils.CloseAllQuietly(toClose.Reverse());
}
