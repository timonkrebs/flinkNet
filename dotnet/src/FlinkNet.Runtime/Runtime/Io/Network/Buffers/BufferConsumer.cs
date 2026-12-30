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

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>
/// Not thread safe class for producing <see cref="IBuffer"/>.
///
/// <para>It reads data written by <see cref="BufferBuilder"/>. Although it is not thread safe and can be used
/// only by one single thread, this thread can be different than the thread using/writing to
/// <see cref="BufferBuilder"/>. Pattern here is simple: one thread writes data to <see cref="BufferBuilder"/>
/// and there can be a different thread reading from it using <see cref="BufferConsumer"/>.</para>
/// </summary>
public sealed class BufferConsumer : IDisposable
{
    private readonly IBuffer _buffer;
    private readonly IPositionMarker _writerPosition;

    /// <summary>Locally cached value of the <see cref="_writerPosition"/> to avoid unnecessary volatile
    /// accesses. The caches of the writer and the reader must be independent of one another, so that the
    /// cached values can not accidentally leak from one to another.</summary>
    private int _cachedWriterPosition;

    /// <summary>Constructs <see cref="BufferConsumer"/> instance with static content of a certain
    /// size.</summary>
    public BufferConsumer(IBuffer buffer, int size)
        : this(buffer, new StaticPositionMarker(-size), 0)
    {
        if (!IsFinished)
        {
            throw new InvalidOperationException(
                "BufferConsumer with static size must be finished after construction!");
        }
    }

    internal BufferConsumer(IBuffer buffer, IPositionMarker currentWriterPosition, int currentReaderPosition)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        ArgumentNullException.ThrowIfNull(currentWriterPosition);

        _buffer = buffer;
        _writerPosition = currentWriterPosition;
        _cachedWriterPosition = currentWriterPosition.Get();
        if (currentReaderPosition > WrittenBytes)
        {
            throw new ArgumentException("Reader position larger than writer position");
        }
        CurrentReaderPosition = currentReaderPosition;
    }

    /// <summary>
    /// Checks whether the <see cref="BufferBuilder"/> has already been finished.
    ///
    /// <para>BEWARE: this method accesses the cached value of the position marker which is only updated after
    /// calls to <see cref="Build"/> and <see cref="Skip"/>!</para>
    /// </summary>
    public bool IsFinished => IPositionMarker.IsFinished(_cachedWriterPosition);

    public bool IsBuffer => _buffer.IsBuffer;

    public BufferDataType DataType => _buffer.DataType;

    public bool IsRecycled => _buffer.IsRecycled;

    public int WrittenBytes => IPositionMarker.GetAbsolute(_cachedWriterPosition);

    /// <summary>Returns true if there is new data available for reading.</summary>
    public bool IsDataAvailable => CurrentReaderPosition < IPositionMarker.GetAbsolute(_writerPosition.Get());

    internal int CurrentReaderPosition { get; private set; }

    internal bool IsStartOfDataBuffer =>
        _buffer.DataType == BufferDataType.DataBuffer && CurrentReaderPosition == 0;

    internal int BufferSize => _buffer.MaxCapacity;

    /// <returns>sliced <see cref="IBuffer"/> containing the not yet consumed data. Returned
    /// <see cref="IBuffer"/> shares the reference counter with the parent <see cref="BufferConsumer"/> - in
    /// order to recycle memory both of them must be recycled/closed.</returns>
    public IBuffer Build()
    {
        _cachedWriterPosition = _writerPosition.Get();
        IBuffer slice = _buffer.ReadOnlySlice(CurrentReaderPosition, WrittenBytes - CurrentReaderPosition);
        CurrentReaderPosition = WrittenBytes;
        return slice.RetainBuffer();
    }

    /// <param name="bytesToSkip">number of bytes to skip from currentReaderPosition</param>
    internal void Skip(int bytesToSkip)
    {
        _cachedWriterPosition = _writerPosition.Get();
        if (bytesToSkip > WrittenBytes - CurrentReaderPosition)
        {
            throw new InvalidOperationException("bytes to skip beyond readable range");
        }
        CurrentReaderPosition += bytesToSkip;
    }

    /// <summary>
    /// Returns a retained copy with separate indexes. This allows to read from the same memory segment twice.
    ///
    /// <para>WARNING: the newly returned <see cref="BufferConsumer"/> will have its reader index copied from
    /// the original buffer. In other words, data already consumed before copying will not be visible to the
    /// returned copies.</para>
    /// </summary>
    /// <returns>a retained copy of self with separate indexes</returns>
    public BufferConsumer Copy() => CopyWithReaderPosition(CurrentReaderPosition);

    /// <summary>
    /// Returns a retained copy with separate indexes and sets the reader position to the given value. This
    /// allows to read from the same memory segment twice starting from the supplied position.
    /// </summary>
    /// <param name="readerPosition">the new reader position. Can be less than the
    /// <see cref="CurrentReaderPosition"/>, but may not exceed the current writer's position.</param>
    /// <returns>a retained copy of self with separate indexes</returns>
    public BufferConsumer CopyWithReaderPosition(int readerPosition) =>
        new(_buffer.RetainBuffer(), _writerPosition, readerPosition);

    public void Dispose()
    {
        if (!_buffer.IsRecycled)
        {
            _buffer.RecycleBuffer();
        }
    }

    public string ToDebugString(bool includeHash)
    {
        using BufferConsumer copiedBufferConsumer = Copy();
        IBuffer buffer = copiedBufferConsumer.Build();
        try
        {
            return buffer.ToDebugString(includeHash);
        }
        finally
        {
            buffer.RecycleBuffer();
        }
    }

    /// <summary>The position of a writer that has already finished.</summary>
    private sealed class StaticPositionMarker(int position) : IPositionMarker
    {
        public int Get() => position;
    }
}
