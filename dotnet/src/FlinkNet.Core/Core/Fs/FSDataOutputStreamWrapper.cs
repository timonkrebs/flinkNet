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
/// Simple forwarding wrapper around <see cref="FSDataOutputStream"/>.
///
/// <para>PORT NOTE: see <see cref="FSDataInputStreamWrapper"/> for the reason why the methods call
/// <see cref="GC.KeepAlive"/>.</para>
/// </summary>
[Internal]
public class FSDataOutputStreamWrapper : FSDataOutputStream, IWrappingProxy<FSDataOutputStream>
{
    protected readonly FSDataOutputStream OutputStream;

    public FSDataOutputStreamWrapper(FSDataOutputStream outputStream)
    {
        ArgumentNullException.ThrowIfNull(outputStream);
        OutputStream = outputStream;
    }

    public FSDataOutputStream WrappedDelegate => OutputStream;

    public override long GetPos() => KeepAlive(OutputStream.GetPos());

    public override void Flush()
    {
        OutputStream.Flush();
        GC.KeepAlive(this);
    }

    public override async Task FlushAsync(CancellationToken cancellationToken)
    {
        await OutputStream.FlushAsync(cancellationToken).ConfigureAwait(false);
        GC.KeepAlive(this);
    }

    public override void Sync()
    {
        OutputStream.Sync();
        GC.KeepAlive(this);
    }

    public override void WriteByte(byte value)
    {
        OutputStream.WriteByte(value);
        GC.KeepAlive(this);
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        OutputStream.Write(buffer, offset, count);
        GC.KeepAlive(this);
    }

    public override void Write(ReadOnlySpan<byte> buffer)
    {
        OutputStream.Write(buffer);
        GC.KeepAlive(this);
    }

    public override async Task WriteAsync(
        byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        await OutputStream.WriteAsync(buffer, offset, count, cancellationToken).ConfigureAwait(false);
        GC.KeepAlive(this);
    }

    public override async ValueTask WriteAsync(
        ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        await OutputStream.WriteAsync(buffer, cancellationToken).ConfigureAwait(false);
        GC.KeepAlive(this);
    }

    public override bool CanRead => OutputStream.CanRead;

    public override bool CanSeek => OutputStream.CanSeek;

    public override bool CanWrite => OutputStream.CanWrite;

    public override bool CanTimeout => OutputStream.CanTimeout;

    public override int WriteTimeout
    {
        get => OutputStream.WriteTimeout;
        set => OutputStream.WriteTimeout = value;
    }

    public override long Length => KeepAlive(OutputStream.Length);

    public override long Position
    {
        get => KeepAlive(OutputStream.Position);
        set
        {
            OutputStream.Position = value;
            GC.KeepAlive(this);
        }
    }

    public override long Seek(long offset, SeekOrigin origin) => KeepAlive(OutputStream.Seek(offset, origin));

    public override void SetLength(long value)
    {
        OutputStream.SetLength(value);
        GC.KeepAlive(this);
    }

    public override int Read(byte[] buffer, int offset, int count) =>
        OutputStream.Read(buffer, offset, count);

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            OutputStream.Dispose();
        }
        base.Dispose(disposing);
    }

    private T KeepAlive<T>(T result)
    {
        GC.KeepAlive(this);
        return result;
    }
}
