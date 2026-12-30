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
using FlinkNet.Runtime.Io.Disk;
using FlinkNet.Runtime.Io.Network.Buffers;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Disk;

/// <summary>Not in Java: tests for the <see cref="FileBasedBufferIterator"/>.</summary>
public sealed class FileBasedBufferIteratorTest : IDisposable
{
    private readonly RefCountedFile _file = new(System.IO.Path.GetTempFileName());

    public FileBasedBufferIteratorTest() => File.WriteAllBytes(_file.File, [1, 2, 3, 4, 5, 6, 7]);

    public void Dispose() => File.Delete(_file.File);

    [Theory]
    [InlineData(7, new[] { 3, 3, 1 })]
    [InlineData(6, new[] { 3, 3 })]
    [InlineData(2, new[] { 2 })]
    [InlineData(0, new int[0])]
    public void TestRead(int bytesToRead, int[] sizes)
    {
        using var iterator = new FileBasedBufferIterator(_file, bytesToRead, bufferSize: 3);
        Assert.Throws<InvalidOperationException>(() => iterator.Current);

        var buffers = new List<IBuffer>();
        while (iterator.MoveNext())
        {
            buffers.Add(iterator.Current);
        }

        Assert.Equal(sizes, buffers.Select(buffer => buffer.Size));
        Assert.Equal(sizes, buffers.Select(buffer => buffer.MaxCapacity));
        Assert.Equal(
            Enumerable.Range(1, bytesToRead).Select(i => (byte)i),
            buffers.SelectMany(buffer => buffer.GetReadableSpan().ToArray()));
        Assert.False(iterator.MoveNext());
    }

    /// <summary>The file is deleted as soon as nobody needs it anymore.</summary>
    [Fact]
    public void TestDispose()
    {
        var iterator = new FileBasedBufferIterator(_file, 7, 3);
        Assert.Equal(2, _file.ReferenceCounter);
        _file.Release();
        Assert.True(File.Exists(_file.File));

        iterator.Dispose();
        Assert.False(File.Exists(_file.File));
        iterator.Dispose();
        Assert.Equal(0, _file.ReferenceCounter);
        Assert.Throws<ObjectDisposedException>(() => iterator.MoveNext());
    }

    [Fact]
    public void TestFileIsTooShort()
    {
        using var iterator = new FileBasedBufferIterator(_file, 8, 7);
        Assert.True(iterator.MoveNext());
        InvalidOperationException exception =
            Assert.Throws<InvalidOperationException>(() => iterator.MoveNext());
        Assert.Equal($"unexpected end of file, file = {_file.File}, offset=7", exception.Message);
    }

    [Fact]
    public void TestInvalidArguments()
    {
        Assert.ThrowsAny<ArgumentException>(() => new FileBasedBufferIterator(_file, -1, 1));
        Assert.ThrowsAny<ArgumentException>(() => new FileBasedBufferIterator(_file, 1, 0));
        Assert.Equal(1, _file.ReferenceCounter);
    }
}
