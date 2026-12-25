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

/// <summary>
/// This class is a <see cref="IWrappingProxy{T}"/> for <see cref="FSDataOutputStream"/> that is used to
/// implement a safety net against unclosed streams.
///
/// <para>See <see cref="SafetyNetCloseableRegistry"/> for more details on how this is utilized.</para>
/// </summary>
[Internal]
public class ClosingFSDataOutputStream
    : FSDataOutputStreamWrapper, IWrappingProxyCloseable<FSDataOutputStream>
{
    private readonly SafetyNetCloseableRegistry _registry;
    private readonly string _debugInfo;
    private int _isClosed;

    protected ClosingFSDataOutputStream(
        FSDataOutputStream wrapped, SafetyNetCloseableRegistry registry, string debugInfo)
        : base(wrapped)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(debugInfo);
        _registry = registry;
        _debugInfo = debugInfo;
    }

    ~ClosingFSDataOutputStream() => Dispose(false);

    public bool IsClosed => Volatile.Read(ref _isClosed) != 0;

    /// <summary>Guards a stream: the registry closes it, unless it is closed before.</summary>
    /// <param name="wrapped">The stream to guard.</param>
    /// <param name="registry">The registry that closes the stream.</param>
    /// <param name="debugInfo">Tells in messages which stream it is, for example the path of its
    /// file.</param>
    /// <exception cref="IOException">if the registry is already closed. The stream is then closed,
    /// too.</exception>
    public static ClosingFSDataOutputStream WrapSafe(
        FSDataOutputStream wrapped, SafetyNetCloseableRegistry registry, string debugInfo = "")
    {
        var outputStream = new ClosingFSDataOutputStream(wrapped, registry, debugInfo);
        registry.RegisterCloseable(outputStream);
        return outputStream;
    }

    public override bool Equals(object? obj) =>
        obj is ClosingFSDataOutputStream that && OutputStream.Equals(that.OutputStream);

    public override int GetHashCode() => OutputStream.GetHashCode();

    public override string ToString() =>
        "ClosingFSDataOutputStream(" + OutputStream + ") : " + _debugInfo;

    protected override void Dispose(bool disposing)
    {
        if (!disposing)
        {
            // there is no registry if the constructor has thrown an exception
            _registry?.CloseUnreachable(this);
        }
        else if (Interlocked.Exchange(ref _isClosed, 1) == 0)
        {
            _registry.UnregisterCloseable(this);
            base.Dispose(disposing);
        }
    }
}
