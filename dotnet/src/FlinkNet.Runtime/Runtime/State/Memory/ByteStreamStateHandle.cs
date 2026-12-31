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

namespace FlinkNet.Runtime.State.Memory;

/// <summary>A state handle that contains stream state in a byte array.</summary>
public class ByteStreamStateHandle : IStreamStateHandle
{
    /// <summary>Creates a new handle containing the given data.</summary>
    /// <param name="handleName">A unique name by which this state handle is identified and compared. Like a
    /// filename, all handles with the exact same name must also have the exact same content in data.</param>
    /// <param name="data">The state data.</param>
    public ByteStreamStateHandle(string handleName, byte[] data)
    {
        ArgumentNullException.ThrowIfNull(handleName);
        ArgumentNullException.ThrowIfNull(data);
        HandleName = handleName;
        Data = data;
    }

    /// <summary>The state data.</summary>
    public byte[] Data { get; }

    /// <summary>A unique name by which this state handle is identified and compared.</summary>
    public string HandleName { get; }

    /// <inheritdoc/>
    public FSDataInputStream OpenInputStream() => new ByteStateHandleInputStream(Data);

    /// <inheritdoc/>
    public byte[] AsBytesIfInMemory() => Data;

    /// <inheritdoc/>
    public PhysicalStateHandleID StreamStateHandleID => new(HandleName);

    /// <inheritdoc/>
    public void DiscardState()
    {
    }

    /// <inheritdoc/>
    public long StateSize => Data.Length;

    /// <inheritdoc/>
    public void CollectSizeStats(StateObjectSizeStatsCollector collector) =>
        collector.Add(StateObjectLocation.LocalMemory, StateSize);

    public override bool Equals(object? obj) =>
        obj is ByteStreamStateHandle that && HandleName == that.HandleName;

    public override int GetHashCode() => HandleName.GetHashCode();

    public override string ToString() =>
        $"ByteStreamStateHandle{{handleName='{HandleName}', dataBytes={Data.Length}}}";

    /// <summary>An input stream view on a byte array.</summary>
    private sealed class ByteStateHandleInputStream(byte[] data) : FSDataInputStream
    {
        private int _index;

        public override void Seek(long desired) =>
            _index = desired >= 0 && desired <= data.Length
                ? (int)desired
                : throw new IOException("position out of bounds");

        public override long GetPos() => _index;

        public override int ReadByte() => _index < data.Length ? data[_index++] : -1;

        public override int Read(byte[] buffer, int offset, int count)
        {
            ValidateBufferArguments(buffer, offset, count);
            return Read(buffer.AsSpan(offset, count));
        }

        public override int Read(Span<byte> buffer)
        {
            int bytesToCopy = Math.Min(buffer.Length, data.Length - _index);
            data.AsSpan(_index, bytesToCopy).CopyTo(buffer);
            _index += bytesToCopy;
            return bytesToCopy;
        }

        public override bool CanRead => true;

        public override bool CanSeek => true;

        public override bool CanWrite => false;

        public override long Length => data.Length;

        public override long Position
        {
            get => _index;
            set => Seek(value);
        }

        public override long Seek(long offset, SeekOrigin origin)
        {
            Seek(offset + origin switch
            {
                SeekOrigin.Begin => 0,
                SeekOrigin.Current => _index,
                _ => data.Length,
            });
            return _index;
        }

        public override void Flush()
        {
        }

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
