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
/// Simple forwarding wrapper around <see cref="FSDataInputStream"/>.
///
/// <para>PORT NOTE: a subclass can have a finalizer that closes the wrapped stream. The garbage collector may
/// call it while the last method of an object is still running, unless the method uses the object at the end.
/// This is what <see cref="GC.KeepAlive"/> is for. Without it, a stream could be closed in the middle of a
/// call.</para>
/// </summary>
[Internal]
public class FSDataInputStreamWrapper : FSDataInputStream, IWrappingProxy<FSDataInputStream>
{
    protected readonly FSDataInputStream InputStream;

    public FSDataInputStreamWrapper(FSDataInputStream inputStream)
    {
        ArgumentNullException.ThrowIfNull(inputStream);
        InputStream = inputStream;
    }

    public FSDataInputStream WrappedDelegate => InputStream;

    public override void Seek(long desired)
    {
        InputStream.Seek(desired);
        GC.KeepAlive(this);
    }

    public override long GetPos() => KeepAlive(InputStream.GetPos());

    public override int ReadByte() => KeepAlive(InputStream.ReadByte());

    public override int Read(byte[] buffer, int offset, int count) =>
        KeepAlive(InputStream.Read(buffer, offset, count));

    public override int Read(Span<byte> buffer) => KeepAlive(InputStream.Read(buffer));

    public override async Task<int> ReadAsync(
        byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        int read = await InputStream.ReadAsync(buffer, offset, count, cancellationToken)
            .ConfigureAwait(false);
        return KeepAlive(read);
    }

    public override async ValueTask<int> ReadAsync(
        Memory<byte> buffer, CancellationToken cancellationToken = default) =>
        KeepAlive(await InputStream.ReadAsync(buffer, cancellationToken).ConfigureAwait(false));

    public override void CopyTo(Stream destination, int bufferSize)
    {
        InputStream.CopyTo(destination, bufferSize);
        GC.KeepAlive(this);
    }

    public override async Task CopyToAsync(
        Stream destination, int bufferSize, CancellationToken cancellationToken)
    {
        await InputStream.CopyToAsync(destination, bufferSize, cancellationToken).ConfigureAwait(false);
        GC.KeepAlive(this);
    }

    public override bool CanRead => InputStream.CanRead;

    public override bool CanSeek => InputStream.CanSeek;

    public override bool CanWrite => InputStream.CanWrite;

    public override bool CanTimeout => InputStream.CanTimeout;

    public override int ReadTimeout
    {
        get => InputStream.ReadTimeout;
        set => InputStream.ReadTimeout = value;
    }

    public override long Length => KeepAlive(InputStream.Length);

    public override long Position
    {
        get => KeepAlive(InputStream.Position);
        set
        {
            InputStream.Position = value;
            GC.KeepAlive(this);
        }
    }

    public override long Seek(long offset, SeekOrigin origin) => KeepAlive(InputStream.Seek(offset, origin));

    public override void SetLength(long value) => InputStream.SetLength(value);

    public override void Write(byte[] buffer, int offset, int count) =>
        InputStream.Write(buffer, offset, count);

    public override void Flush() => InputStream.Flush();

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            InputStream.Dispose();
        }
        base.Dispose(disposing);
    }

    private T KeepAlive<T>(T result)
    {
        GC.KeepAlive(this);
        return result;
    }
}
