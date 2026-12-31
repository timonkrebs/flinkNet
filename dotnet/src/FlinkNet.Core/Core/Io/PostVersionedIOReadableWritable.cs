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
using FlinkNet.Core.Memory;

namespace FlinkNet.Core.Io;

/// <summary>A <see cref="VersionedIOReadableWritable"/> which allows to differentiate whether the previous
/// data was versioned with a <see cref="VersionedIOReadableWritable"/>. This can be used if previously
/// written data was not versioned, and is to be migrated to a versioned format.</summary>
[Internal]
public abstract class PostVersionedIOReadableWritable : VersionedIOReadableWritable
{
    /// <summary>NOTE: CANNOT CHANGE!</summary>
    private static ReadOnlySpan<byte> VersionedIdentifier => [0xF1, 0xCD, 0x85, 0x9F];

    /// <summary>Read from the provided <paramref name="input"/>. A flag <paramref name="wasVersioned"/> can
    /// be used to determine whether or not the data to read was previously written by a
    /// <see cref="VersionedIOReadableWritable"/>.</summary>
    protected abstract void Read(IDataInputView input, bool wasVersioned);

    public override void Write(IDataOutputView output)
    {
        output.Write(VersionedIdentifier.ToArray());
        base.Write(output);
    }

    /// <summary>This read attempts to first identify if the input stream contains the special identifier by
    /// reading and buffering the first few bytes. If identified to be versioned, the usual version resolution
    /// read path in <see cref="VersionedIOReadableWritable.Read(IDataInputView)"/> is invoked. Otherwise, we
    /// "reset" the input stream by pushing back the read buffered bytes into the stream.</summary>
    public void Read(Stream inputStream)
    {
        ArgumentNullException.ThrowIfNull(inputStream);
        byte[] start = new byte[VersionedIdentifier.Length];
        int totalRead = inputStream.ReadAtLeast(start, start.Length, throwOnEndOfStream: false);

        if (start.AsSpan().SequenceEqual(VersionedIdentifier))
        {
            var inputView = new DataInputViewStreamWrapper(inputStream);
            base.Read(inputView);
            Read(inputView, true);
        }
        else
        {
            var resetStream = new PushbackStream(start.AsMemory(0, totalRead), inputStream);
            Read(new DataInputViewStreamWrapper(resetStream), false);
        }
    }

    /// <summary>We do not support reading from a <see cref="IDataInputView"/>, because it does not support
    /// pushing back already read bytes.</summary>
    public sealed override void Read(IDataInputView input) =>
        throw new NotSupportedException("PostVersionedIOReadableWritable cannot read from a DataInputView.");

    /// <summary>Returns some bytes before those of another stream.</summary>
    private sealed class PushbackStream(ReadOnlyMemory<byte> start, Stream rest) : Stream
    {
        private ReadOnlyMemory<byte> _start = start;

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override int Read(Span<byte> buffer)
        {
            if (_start.IsEmpty)
            {
                return rest.Read(buffer);
            }
            int count = Math.Min(buffer.Length, _start.Length);
            _start.Span[..count].CopyTo(buffer);
            _start = _start[count..];
            return count;
        }

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override void Flush()
        {
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
