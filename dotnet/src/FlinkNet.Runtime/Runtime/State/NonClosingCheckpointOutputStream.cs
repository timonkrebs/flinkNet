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

using FlinkNet.Util;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.State;

/// <summary>Abstract class to implement custom checkpoint output streams which should not be closable for
/// user code.</summary>
/// <typeparam name="T">type of the returned state handle.</typeparam>
public abstract class NonClosingCheckpointOutputStream<T> : Stream
    where T : class, IStreamStateHandle
{
    private readonly ResourceGuard _resourceGuard = new();

    /// <summary>Cancelled when the stream is discarded.</summary>
    private readonly CancellationTokenSource _discarded = new();

    private protected NonClosingCheckpointOutputStream(CheckpointStateOutputStream output)
    {
        ArgumentNullException.ThrowIfNull(output);
        Delegate = output;
    }

    /// <summary>This property should not be public so as to not expose internals to user code.</summary>
    internal CheckpointStateOutputStream Delegate { get; }

    /// <inheritdoc/>
    public override bool CanRead => false;

    /// <inheritdoc/>
    public override bool CanSeek => false;

    /// <inheritdoc/>
    public override bool CanWrite => true;

    /// <inheritdoc/>
    public override long Length => throw new NotSupportedException();

    /// <inheritdoc/>
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    /// <inheritdoc/>
    public override void Flush() => Delegate.Flush();

    /// <inheritdoc/>
    public override void WriteByte(byte value) => Delegate.WriteByte(value);

    /// <inheritdoc/>
    public override void Write(byte[] buffer, int offset, int count) => Delegate.Write(buffer, offset, count);

    /// <inheritdoc/>
    public override void Write(ReadOnlySpan<byte> buffer) => Delegate.Write(buffer);

    /// <inheritdoc/>
    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    /// <inheritdoc/>
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    /// <inheritdoc/>
    public override void SetLength(long value) => throw new NotSupportedException();

    /// <summary>
    /// Does nothing.
    ///
    /// <para>Users should not be able to actually close the stream, it is closed by the system. TODO if we
    /// want to support async writes, this call could trigger a callback to the snapshot context that a handle
    /// is available.</para>
    /// </summary>
    protected override void Dispose(bool disposing)
    {
    }

    /// <summary>Returns a <see cref="ResourceGuard.Lease"/> that prevents closing this stream. To allow the
    /// system to close this stream, each of the acquired leases need to call
    /// <see cref="ResourceGuard.Lease.Dispose"/>, on their acquired leases.</summary>
    public ResourceGuard.Lease AcquireLease() => _resourceGuard.AcquireResource();

    /// <summary>This method should not be public so as to not expose internals to user code. Closes the
    /// underlying stream and returns a state handle.</summary>
    internal abstract T? CloseAndGetHandle();

    /// <summary>Waits until all leases are released, closes the underlying stream and returns its state
    /// handle.</summary>
    private protected IStreamStateHandle? CloseAndGetHandleAfterLeasesReleased()
    {
        WaitForLeases();
        return Delegate.CloseAndGetHandle();
    }

    /// <summary>Closes the stream without keeping what was written. Any thread can call this method. Another
    /// one that waits for leases stops waiting, and the user code can't write any longer.</summary>
    internal void Discard()
    {
        _discarded.Cancel();
        Delegate.Dispose();
    }

    /// <summary>
    /// Waits until all leases are released. After that, the user code must not write any longer.
    ///
    /// <para>PORT NOTE: in Java, a snapshot that is cancelled interrupts the thread that waits. The stream is
    /// then closed as if it was complete, so that nobody deletes what has been written.</para>
    /// </summary>
    /// <exception cref="OperationCanceledException">If the stream was discarded.</exception>
    /// <exception cref="IOException">If the thread was interrupted. The stream is discarded
    /// then.</exception>
    internal void WaitForLeases()
    {
        try
        {
            _resourceGuard.CloseInterruptibly(_discarded.Token);
        }
        catch (ThreadInterruptedException e)
        {
            Discard();
            Interruption.Restore();
            throw new IOException("Interrupted while awaiting handle.", e);
        }
    }
}
