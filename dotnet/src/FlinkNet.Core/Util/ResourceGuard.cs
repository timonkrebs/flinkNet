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

using FlinkNet.Util.Concurrent;

namespace FlinkNet.Util;

/// <summary>This class is a guard for shared resources with the following invariants. The resource can be
/// acquired by multiple clients in parallel through the <see cref="AcquireResource"/> call. As a result of
/// the call, each client gets a <see cref="Lease"/>. The <see cref="Lease.Dispose"/> method of the lease
/// releases the resources and reduces the client count in the <see cref="ResourceGuard"/> object. The
/// protected resource should only be disposed once the corresponding resource guard is successfully closed,
/// but the guard can only be closed once all clients that acquired a lease for the guarded resource have
/// released it. Before this is happened, the call to <see cref="Dispose"/> will block until the
/// zero-open-leases condition is triggered. After the resource guard is closed, calls to
/// <see cref="AcquireResource"/> will fail with exception. Notice that, obviously clients are responsible to
/// release the resource after usage. All clients are considered equal, i.e. there is only a global count
/// maintained how many times the resource was acquired but not by whom.</summary>
public sealed class ResourceGuard : IDisposable
{
    /// <summary>The object that serves as lock for count and the closed-flag.</summary>
    private readonly object _lock = new();

    /// <summary>Number of clients that have ongoing access to the resource.</summary>
    private volatile int _leaseCount;

    /// <summary>This flag indicated if it is still possible to acquire access to the resource.</summary>
    private volatile bool _isClosed;

    /// <summary>Acquired access from one new client for the guarded resource.</summary>
    /// <exception cref="IOException">when the resource guard is already closed.</exception>
    public Lease AcquireResource()
    {
        using (Synchronized.On(_lock))
        {
            if (_isClosed)
            {
                throw new IOException("Resource guard was already closed.");
            }
            _leaseCount++;
        }
        return new Lease(this);
    }

    /// <summary>Releases access for one client of the guarded resource. This method must only be called after
    /// a matching call to <see cref="AcquireResource"/>.</summary>
    private void ReleaseResource()
    {
        using (Synchronized.On(_lock))
        {
            _leaseCount--;

            if (_isClosed && _leaseCount == 0)
            {
                Monitor.PulseAll(_lock);
            }
        }
    }

    /// <summary>Like <see cref="CloseUninterruptibly"/>, but stops waiting if the thread is
    /// interrupted.</summary>
    /// <exception cref="ThreadInterruptedException">If the thread has been interrupted. The guard is closed
    /// nevertheless.</exception>
    public void CloseInterruptibly() => CloseInterruptibly(CancellationToken.None);

    /// <summary>Like <see cref="CloseInterruptibly()"/>, but also stops waiting if this is
    /// cancelled.</summary>
    /// <exception cref="OperationCanceledException">If this was cancelled. The guard is closed
    /// nevertheless.</exception>
    internal void CloseInterruptibly(CancellationToken cancellationToken)
    {
        using CancellationTokenRegistration registration = cancellationToken.Register(WakeUpWaiting);
        using (Synchronized.On(_lock))
        {
            _isClosed = true;

            while (_leaseCount > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                Monitor.Wait(_lock);
            }
        }
    }

    private void WakeUpWaiting()
    {
        using (Synchronized.On(_lock))
        {
            Monitor.PulseAll(_lock);
        }
    }

    /// <summary>If the current thread is interrupted while waiting for the close method to complete, then it
    /// will continue to wait. When the thread does return from this method it is interrupted again.</summary>
    public void CloseUninterruptibly()
    {
        bool isInterrupted = false;
        while (true)
        {
            try
            {
                CloseInterruptibly();
                break;
            }
            catch (ThreadInterruptedException)
            {
                isInterrupted = true;
            }
        }

        if (isInterrupted)
        {
            Thread.CurrentThread.Interrupt();
        }
    }

    /// <summary>Closed the resource guard. This method will block until all calls to
    /// <see cref="AcquireResource"/> have seen their matching call to <see cref="Lease.Dispose"/>.</summary>
    public void Dispose() => CloseUninterruptibly();

    /// <summary>Returns true if the resource guard is closed, i.e. after <see cref="Dispose"/> was
    /// called.</summary>
    public bool IsClosed => _isClosed;

    /// <summary>Returns the current count of open leases.</summary>
    public int LeaseCount => _leaseCount;

    /// <summary>A lease is issued by the <see cref="ResourceGuard"/> as result of calls to
    /// <see cref="AcquireResource"/>. The owner of the lease can release it via the <see cref="Dispose"/>
    /// call.</summary>
    public sealed class Lease : IDisposable
    {
        private ResourceGuard? _guard;

        internal Lease(ResourceGuard guard) => _guard = guard;

        public void Dispose() => Interlocked.Exchange(ref _guard, null)?.ReleaseResource();
    }
}
