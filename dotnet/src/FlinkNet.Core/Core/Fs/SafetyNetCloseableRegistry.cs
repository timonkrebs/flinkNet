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
using Microsoft.Extensions.Logging;

namespace FlinkNet.Core.Fs;

/// <summary>
/// This implementation of an <see cref="AbstractAutoCloseableRegistry{TCloseable}"/> registers
/// <see cref="IWrappingProxyCloseable{T}"/>. When the proxy becomes subject to garbage collection, this
/// registry takes care of closing what it wraps, to avoid resource leaks. For this, the finalizer of the
/// proxy has to call <see cref="CloseUnreachable"/>.
///
/// <para>Other than that, it works like a normal <see cref="CloseableRegistry"/>.</para>
///
/// <para>All methods in this class are thread-safe.</para>
///
/// <para>PORT NOTE: Java tracks the proxies with phantom references, and closes the resources in a thread
/// of its own.</para>
/// </summary>
[Internal]
public class SafetyNetCloseableRegistry
    : AbstractAutoCloseableRegistry<IWrappingProxyCloseable<IDisposable>>
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(SafetyNetCloseableRegistry));

    internal SafetyNetCloseableRegistry()
        : base(ReferenceEqualityComparer.Instance)
    {
    }

    /// <summary>Closes what a proxy wraps if it is still registered, because nobody can close the proxy any
    /// more.</summary>
    internal void CloseUnreachable(IWrappingProxyCloseable<IDisposable> proxy)
    {
        // This is called by a finalizer, which must neither take long nor throw an exception
        Task.Run(() =>
        {
            if (GetRegistered(proxy) is { } unclosed && RemoveCloseableInternal(unclosed))
            {
                Log.LogWarning("Closing unclosed resource via safety-net: {Resource}", proxy);
                try
                {
                    unclosed.Dispose();
                }
                catch (Exception e)
                {
                    Log.LogDebug(e, "Error while closing resource via safety-net");
                }
            }
        });
    }

    protected override IDisposable? GetRegistered(IWrappingProxyCloseable<IDisposable> closeable) =>
        WrappingProxyUtil.StripProxy(closeable);

    /// <summary>This implementation doesn't imply any exception during closing due to backward
    /// compatibility.</summary>
    protected override void DoClose(IReadOnlyList<IDisposable> toClose) =>
        IOUtils.CloseAllQuietly(toClose);
}
