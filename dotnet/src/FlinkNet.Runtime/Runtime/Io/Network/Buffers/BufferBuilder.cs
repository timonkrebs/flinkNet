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

using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>
/// Not thread safe class for filling in the content of the <see cref="MemorySegment"/>. To access written
/// data please use <see cref="BufferConsumer"/> which allows to build <see cref="IBuffer"/> instances from
/// the written data.
/// </summary>
public sealed class BufferBuilder : IDisposable
{
    private readonly NetworkBuffer _buffer;
    private readonly MemorySegment _memorySegment;
    private readonly SettablePositionMarker _positionMarker = new();

    private bool _bufferConsumerCreated;

    public BufferBuilder(MemorySegment memorySegment, IBufferRecycler recycler)
    {
        _buffer = new NetworkBuffer(memorySegment, recycler);
        _memorySegment = memorySegment;
        MaxCapacity = _buffer.MaxCapacity;
    }

    /// <summary>The data type of the internal buffer.</summary>
    public BufferDataType DataType
    {
        get => _buffer.DataType;
        set => _buffer.DataType = value;
    }

    public bool IsFinished => _positionMarker.IsFinished;

    public bool IsFull => _positionMarker.Cached == MaxCapacity;

    public int WritableBytes => MaxCapacity - _positionMarker.Cached;

    public int CommittedBytes => _positionMarker.Cached;

    public int MaxCapacity { get; private set; }

    /// <summary>
    /// This method always creates a <see cref="BufferConsumer"/> starting from the current writer offset.
    /// Data written to <see cref="BufferBuilder"/> before creation of <see cref="BufferConsumer"/> won't be
    /// visible for that <see cref="BufferConsumer"/>.
    ///
    /// <para>PORT NOTE: Java's consumer fails if this object has already finished.</para>
    /// </summary>
    /// <returns>created matching instance of <see cref="BufferConsumer"/> to this
    /// <see cref="BufferBuilder"/>.</returns>
    public BufferConsumer CreateBufferConsumer() => CreateBufferConsumer(_positionMarker.Cached);

    /// <summary>This method always creates a <see cref="BufferConsumer"/> starting from position 0 of
    /// <see cref="MemorySegment"/>.</summary>
    /// <returns>created matching instance of <see cref="BufferConsumer"/> to this
    /// <see cref="BufferBuilder"/>.</returns>
    public BufferConsumer CreateBufferConsumerFromBeginning() => CreateBufferConsumer(0);

    private BufferConsumer CreateBufferConsumer(int currentReaderPosition)
    {
        if (_bufferConsumerCreated)
        {
            throw new InvalidOperationException("Two BufferConsumer shouldn't exist for one BufferBuilder");
        }
        _bufferConsumerCreated = true;
        return new BufferConsumer(_buffer.RetainBuffer(), _positionMarker, currentReaderPosition);
    }

    /// <summary>Same as <see cref="Append"/> but additionally <see cref="Commit"/> the appending.</summary>
    public int AppendAndCommit(ReadOnlySpan<byte> source)
    {
        int writtenBytes = Append(source);
        Commit();
        return writtenBytes;
    }

    /// <summary>Append as many data as possible from <paramref name="source"/>. Not everything might be
    /// copied if there is not enough space in the underlying <see cref="MemorySegment"/>.</summary>
    /// <returns>number of copied bytes</returns>
    public int Append(ReadOnlySpan<byte> source)
    {
        if (IsFinished)
        {
            throw new InvalidOperationException("The buffer is already finished.");
        }

        int position = _positionMarker.Cached;
        int toCopy = Math.Min(source.Length, MaxCapacity - position);
        source[..toCopy].CopyTo(_memorySegment.AsSpan(position, toCopy));
        _positionMarker.Move(toCopy);
        return toCopy;
    }

    /// <summary>Make the change visible to the readers. This is costly operation (volatile access) thus in
    /// case of bulk writes it's better to commit them all together instead one by one.</summary>
    public void Commit() => _positionMarker.Commit();

    /// <summary>
    /// Mark this <see cref="BufferBuilder"/> and associated <see cref="BufferConsumer"/> as finished - no new
    /// data writes will be allowed.
    ///
    /// <para>This method should be idempotent to handle failures and task interruptions. Check FLINK-8948 for
    /// more details.</para>
    /// </summary>
    /// <returns>number of written bytes.</returns>
    public int Finish()
    {
        int writtenBytes = _positionMarker.MarkFinished();
        Commit();
        return writtenBytes;
    }

    /// <summary>The result capacity can not be greater than allocated memorySegment. It also can not be less
    /// than already written data.</summary>
    public void Trim(int newSize) =>
        MaxCapacity = Math.Min(Math.Max(newSize, _positionMarker.Cached), _buffer.MaxCapacity);

    public void Dispose() => _buffer.RecycleBuffer();

    /// <summary>
    /// Cached writing implementation of <see cref="IPositionMarker"/>.
    ///
    /// <para>Writer (<see cref="BufferBuilder"/>) and reader (<see cref="BufferConsumer"/>) caches must be
    /// implemented independently of one another - so that the cached values can not accidentally leak from
    /// one to another.</para>
    ///
    /// <para>Remember to commit the <see cref="SettablePositionMarker"/> to make the changes visible.</para>
    /// </summary>
    private sealed class SettablePositionMarker : IPositionMarker
    {
        private volatile int _position;

        /// <summary>Locally cached value of volatile <see cref="_position"/> to avoid unnecessary volatile
        /// accesses.</summary>
        private int _cachedPosition;

        public bool IsFinished => IPositionMarker.IsFinished(_cachedPosition);

        public int Cached => IPositionMarker.GetAbsolute(_cachedPosition);

        public int Get() => _position;

        /// <summary>Marks this position as finished and returns the current position.</summary>
        /// <returns>current position as of <see cref="Cached"/></returns>
        public int MarkFinished()
        {
            int currentPosition = Cached;
            _cachedPosition = currentPosition == 0 ? IPositionMarker.FinishedEmpty : -currentPosition;
            return currentPosition;
        }

        public void Move(int offset) => _cachedPosition += offset;

        public void Commit() => _position = _cachedPosition;
    }
}
