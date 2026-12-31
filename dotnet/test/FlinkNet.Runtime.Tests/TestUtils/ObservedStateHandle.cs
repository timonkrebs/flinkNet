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
using FlinkNet.Runtime.State;

namespace FlinkNet.Tests.TestUtils;

/// <summary>A handle whose streams tell when they are read and closed.</summary>
/// <param name="handle">The handle with the state.</param>
/// <param name="onRead">Called before each read.</param>
/// <param name="onOpen">Called for each stream that is opened.</param>
public sealed class ObservedStateHandle(
    IStreamStateHandle handle, Action onRead, Action<ObservedInputStream> onOpen) : IStreamStateHandle
{
    public long StateSize => handle.StateSize;

    public PhysicalStateHandleID StreamStateHandleID => handle.StreamStateHandleID;

    public FSDataInputStream OpenInputStream()
    {
        var stream = new ObservedInputStream(handle.OpenInputStream(), onRead);
        onOpen(stream);
        return stream;
    }

    public byte[]? AsBytesIfInMemory() => null;

    public void DiscardState() => handle.DiscardState();
}

/// <summary>A stream of an <see cref="ObservedStateHandle"/>.</summary>
public sealed class ObservedInputStream(FSDataInputStream stream, Action onRead)
    : FSDataInputStreamWrapper(stream)
{
    /// <summary>The number of times this stream was closed.</summary>
    public int Closed { get; private set; }

    public override int ReadByte()
    {
        BeforeRead();
        return base.ReadByte();
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        BeforeRead();
        return base.Read(buffer, offset, count);
    }

    public override int Read(Span<byte> buffer)
    {
        BeforeRead();
        return base.Read(buffer);
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            Closed++;
        }
        base.Dispose(disposing);
    }

    private void BeforeRead()
    {
        onRead();
        if (Closed > 0)
        {
            throw new IOException("closed");
        }
    }
}
