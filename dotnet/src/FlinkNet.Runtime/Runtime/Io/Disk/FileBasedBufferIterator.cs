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

using System.Collections;
using FlinkNet.Annotations;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Runtime.Io.Disk;

/// <summary>Iterator of <see cref="IBuffer">buffers</see> over file content.</summary>
[Internal]
public sealed class FileBasedBufferIterator : IEnumerator<IBuffer>
{
    private readonly RefCountedFile _file;

    private readonly FileStream _stream;

    private readonly int _bufferSize;

    private IBuffer? _current;

    private int _offset;

    private int _bytesToRead;

    private bool _disposed;

    public FileBasedBufferIterator(RefCountedFile file, int bytesToRead, int bufferSize)
    {
        ArgumentNullException.ThrowIfNull(file);
        ArgumentOutOfRangeException.ThrowIfNegative(bytesToRead);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(bufferSize);
        _stream = new FileStream(
            file.File,
            FileMode.Open,
            FileAccess.Read,
            FileShare.ReadWrite | FileShare.Delete,
            bufferSize: 0);
        _file = file;
        _bufferSize = bufferSize;
        _bytesToRead = bytesToRead;
        file.Retain();
    }

    public IBuffer Current => _current ?? throw new InvalidOperationException("There is no current buffer.");

    object IEnumerator.Current => Current;

    public bool MoveNext()
    {
        if (_bytesToRead <= 0)
        {
            return false;
        }

        byte[] buffer = new byte[Math.Min(_bufferSize, _bytesToRead)];
        int bytesRead = _stream.Read(buffer);
        if (bytesRead == 0)
        {
            throw new InvalidOperationException(
                $"unexpected end of file, file = {_file.File}, offset={_offset}");
        }
        _offset += bytesRead;
        _bytesToRead -= bytesRead;
        _current = new NetworkBuffer(
            MemorySegmentFactory.Wrap(buffer),
            FreeingBufferRecycler.Instance,
            BufferDataType.DataBuffer,
            bytesRead);
        return true;
    }

    public void Reset() => throw new NotSupportedException();

    public void Dispose()
    {
        if (!_disposed)
        {
            _disposed = true;
            _stream.Dispose();
            _file.Release();
        }
    }
}
