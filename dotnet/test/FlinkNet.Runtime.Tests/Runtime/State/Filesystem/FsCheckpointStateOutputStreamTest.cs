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
using FlinkNet.Core.Fs.Local;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Filesystem;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Tests.TestUtils;
using Xunit;
using FsCheckpointStateOutputStream =
    FlinkNet.Runtime.State.Filesystem.FsCheckpointStreamFactory.FsCheckpointStateOutputStream;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Runtime.State.Filesystem;

/// <summary>Tests for the <see cref="FsCheckpointStateOutputStream"/>.</summary>
public sealed class FsCheckpointStateOutputStreamTest : IDisposable
{
    private readonly TemporaryFolder _temp = new();

    public void Dispose() => _temp.Dispose();

    private FsCheckpointStateOutputStream NewStream(
        int bufferSize,
        int threshold,
        bool relativePaths,
        FileSystem? fileSystem = null,
        Path? directory = null) =>
        new(
            directory ?? _temp.NewPath(),
            fileSystem ?? LocalFileSystem.SharedInstance,
            bufferSize,
            threshold,
            relativePaths);

    [Fact]
    public void TestWrongParameters() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => NewStream(4000, 5000, relativePaths: false));

    [Fact]
    public void TestEmptyState()
    {
        using FsCheckpointStateOutputStream stream = NewStream(1024, 512, relativePaths: false);
        Assert.Null(stream.CloseAndGetHandle());
    }

    [Theory]
    [InlineData(999, 1024, 1000, false)] // below the threshold
    [InlineData(1000, 1024, 1000, false)] // Not in Java: exactly the threshold
    [InlineData(1001, 1024, 1000, true)] // Not in Java
    [InlineData(1000, 1000, 1000, false)] // Not in Java: the buffer is full as well
    [InlineData(100, 0, 0, true)] // Not in Java: without a buffer
    [InlineData(896, 1024, 15, true)] // one buffer above the threshold
    [InlineData(576446, 259, 17, true)] // above the threshold
    [InlineData(16678, 4096, 0, true)] // zero threshold
    public void TestStateAroundThreshold(int numBytes, int bufferSize, int threshold, bool expectFile)
    {
        var random = new Random(numBytes);
        var original = new byte[numBytes];
        random.NextBytes(original);
        byte[] bytes = [.. original];

        foreach (bool relativePaths in new[] { true, false })
        {
            using FsCheckpointStateOutputStream stream = NewStream(bufferSize, threshold, relativePaths);

            // the test writes a mixture of writing individual bytes and byte arrays
            int position = 0;
            while (position < bytes.Length)
            {
                Assert.Equal(position, stream.GetPos());
                if (random.Next(2) == 0)
                {
                    stream.WriteByte(bytes[position++]);
                }
                else
                {
                    int remaining = bytes.Length - position;
                    int count = random.Next(10) == 0 ? remaining : random.Next(
                        Math.Min(remaining, 2 * bufferSize));
                    stream.Write(bytes, position, count);
                    position += count;
                }
            }

            IStreamStateHandle handle = stream.CloseAndGetHandle()!;
            Assert.Equal(numBytes, handle.StateSize);
            Assert.Equal(
                !expectFile
                    ? typeof(ByteStreamStateHandle)
                    : relativePaths ? typeof(RelativeFileStateHandle) : typeof(FileStateHandle),
                handle.GetType());

            // make sure the writing process did not alter the original byte array
            Assert.Equal(original, bytes);

            ValidateBytesInStream(handle.OpenInputStream(), bytes);
            handle.DiscardState();
        }
    }

    [Fact]
    public void TestGetPos()
    {
        using (FsCheckpointStateOutputStream stream = NewStream(31, 17, relativePaths: false))
        {
            for (int i = 0; i < 64; i++)
            {
                Assert.Equal(i, stream.GetPos());
                stream.WriteByte(0x42);
            }

            stream.CloseAndGetHandle();
        }

        using (FsCheckpointStateOutputStream stream = NewStream(31, 17, relativePaths: false))
        {
            byte[] data = "testme!"u8.ToArray();
            for (int i = 0; i < 7; i++)
            {
                Assert.Equal(i * (1 + data.Length), stream.GetPos());
                stream.WriteByte(0x42);
                stream.Write(data);
            }

            stream.CloseAndGetHandle();
        }
    }

    /// <summary>Tests that the underlying stream file is deleted upon calling close.</summary>
    [Fact]
    public void TestCleanupWhenClosingStream()
    {
        var file = new DiscardingStream();
        var fileSystem = new TestFileSystem { OnCreate = _ => file, OnDelete = _ => true };
        FsCheckpointStateOutputStream stream = NewStream(4, 0, relativePaths: false, fileSystem);

        // this should create the underlying file stream
        stream.Write([1, 2, 3, 4, 5]);
        Path path = Assert.Single(fileSystem.Created);
        Assert.False(file.IsClosed);

        stream.Dispose();
        Assert.True(file.IsClosed);
        Assert.Equal(path, Assert.Single(fileSystem.Deleted));
    }

    /// <summary>Tests that the underlying stream file is deleted if the closeAndGetHandle method
    /// fails.</summary>
    [Fact]
    public void TestCleanupWhenFailingCloseAndGetHandle()
    {
        var file = new DiscardingStream { OnClose = () => throw new IOException("Test IOException.") };
        var fileSystem = new TestFileSystem { OnCreate = _ => file, OnDelete = _ => true };
        FsCheckpointStateOutputStream stream = NewStream(4, 0, relativePaths: false, fileSystem);

        stream.Write([1, 2, 3, 4, 5]);
        Path path = Assert.Single(fileSystem.Created);

        Assert.Throws<IOException>(() => stream.CloseAndGetHandle());
        Assert.Equal(path, Assert.Single(fileSystem.Deleted));
    }

    /// <summary>Not in Java, which leaves the file open if it can't be written.</summary>
    [Fact]
    public void TestFileIsClosedWhenFlushingFails()
    {
        var file = new DiscardingStream { OnSync = () => throw new IOException("expected") };
        var fileSystem = new TestFileSystem { OnCreate = _ => file, OnDelete = _ => true };
        FsCheckpointStateOutputStream stream = NewStream(4, 0, relativePaths: false, fileSystem);
        stream.WriteByte(1);
        Assert.Throws<IOException>(() => stream.CloseAndGetHandle());
        Assert.True(file.IsClosed);
        Assert.Single(fileSystem.Deleted);
    }

    [Fact]
    public void TestWriteFailsFastWhenClosed()
    {
        FsCheckpointStateOutputStream stream = NewStream(1024, 512, relativePaths: false);
        Assert.False(stream.IsClosed);
        stream.Dispose();
        Assert.True(stream.IsClosed);

        Assert.Throws<IOException>(() => stream.WriteByte(1));
        Assert.Throws<IOException>(() => stream.Write(new byte[4], 1, 2));
        Assert.Throws<IOException>(stream.FlushToFile); // Not in Java
    }

    /// <summary>Not in Java: nothing can be written after the handle was created, and there is only
    /// one.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2000)]
    public void TestFailsWhenCompleted(int size)
    {
        FsCheckpointStateOutputStream stream = NewStream(1024, 512, relativePaths: false);
        stream.Write(new byte[size]);
        IStreamStateHandle handle = stream.CloseAndGetHandle()!;
        Assert.True(stream.IsClosed);
        Assert.Throws<IOException>(() => stream.CloseAndGetHandle());
        Assert.Throws<IOException>(() => stream.WriteByte(1));
        Assert.Throws<IOException>(stream.FlushToFile);

        // now, closing the stream does not delete the state
        stream.Dispose();
        ValidateBytesInStream(handle.OpenInputStream(), new byte[size]);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestMixedBelowAndAboveThreshold(bool relativePaths)
    {
        var random = new Random(1);
        byte[] NewState(int size)
        {
            var state = new byte[size];
            random.NextBytes(state);
            return state;
        }

        byte[] state1 = NewState(1274673);
        byte[] state2 = NewState(1);
        byte[] state3 = [];
        byte[] state4 = NewState(177);

        string directory = _temp.NewFolder();
        FsCheckpointStateOutputStream Factory() =>
            NewStream(1024, 15, relativePaths, directory: TemporaryFolder.ToPath(directory));

        FsCheckpointStateOutputStream stream1 = Factory();
        FsCheckpointStateOutputStream stream2 = Factory();
        FsCheckpointStateOutputStream stream3 = Factory();
        stream1.Write(state1);
        stream2.Write(state2);
        stream3.Write(state3);

        var handle1 = Assert.IsAssignableFrom<FileStateHandle>(stream1.CloseAndGetHandle());
        var handle2 = Assert.IsType<ByteStreamStateHandle>(stream2.CloseAndGetHandle());

        // nothing was written to the stream, so it will return nothing
        Assert.Null(stream3.CloseAndGetHandle());

        // use with a using statement
        IStreamStateHandle handle4;
        using (FsCheckpointStateOutputStream stream4 = Factory())
        {
            stream4.Write(state4);
            handle4 = stream4.CloseAndGetHandle()!;
        }

        // close before accessing handle
        FsCheckpointStateOutputStream stream5 = Factory();
        stream5.Write(state4);
        stream5.Dispose();
        Assert.Throws<IOException>(() => stream5.CloseAndGetHandle());

        ValidateBytesInStream(handle1.OpenInputStream(), state1);
        handle1.DiscardState();
        Assert.False(File.Exists(handle1.FilePath.GetPath()));
        Assert.NotEmpty(Directory.GetFileSystemEntries(directory));

        ValidateBytesInStream(handle2.OpenInputStream(), state2);
        handle2.DiscardState();
        Assert.NotEmpty(Directory.GetFileSystemEntries(directory));

        ValidateBytesInStream(handle4.OpenInputStream(), state4);
        handle4.DiscardState();
        Assert.Empty(Directory.GetFileSystemEntries(directory));
    }

    /// <summary>This test checks that the stream does not check and clean the parent directory when
    /// encountering a write error.</summary>
    [Fact]
    public void TestStreamDoesNotTryToCleanUpParentOnError()
    {
        // PORT NOTE: Java makes the directory read-only, which does not stop the root user
        var fileSystem = new TestFileSystem { OnCreate = _ => throw new IOException("expected") };
        Path directory = _temp.NewPath();
        FsCheckpointStateOutputStream stream1 = NewStream(
            1024, 1, relativePaths: false, fileSystem, directory);
        FsCheckpointStateOutputStream stream2 = NewStream(
            1024, 1, relativePaths: false, fileSystem, directory);
        stream1.Write(new byte[61]);
        stream2.Write(new byte[61]);

        Assert.Throws<IOException>(() => stream1.CloseAndGetHandle());
        stream2.Dispose();

        // no delete call must have happened, and the directory must still exist
        Assert.Empty(fileSystem.Deleted);
        Assert.True(Directory.Exists(directory.GetPath()));
    }

    /// <summary>FLINK-28984. This test checks that the inner stream should be closed when Dispose() and
    /// FlushToFile() run concurrently.</summary>
    [Fact]
    public void TestCleanupWhenCloseableRegistryClosedBeforeCreatingStream()
    {
        using var creatingFile = new ManualResetEventSlim();
        using var continueCreation = new ManualResetEventSlim();
        var file = new DiscardingStream();
        var fileSystem = new TestFileSystem
        {
            OnCreate = _ =>
            {
                creatingFile.Set();
                continueCreation.Wait();
                return file;
            },
            OnDelete = _ => true,
        };

        FsCheckpointStateOutputStream stream = NewStream(1024, 1, relativePaths: false, fileSystem);
        var registry = new CloseableRegistry();
        registry.RegisterCloseable(stream);

        TestThread flushing = TestThread.Start(stream.FlushToFile);
        creatingFile.Wait();
        Assert.False(stream.IsClosed);

        // closing has to wait until the file is created
        TestThread closing = TestThread.Start(registry.Dispose);
        closing.WaitUntilWaiting();
        Assert.False(stream.IsClosed);
        Assert.False(file.IsClosed);

        continueCreation.Set();
        flushing.Sync();
        closing.Sync();
        Assert.True(stream.IsClosed);
        Assert.True(file.IsClosed);
        Assert.Single(fileSystem.Deleted);
    }

    /// <summary>Not in Java: a file that can't be created or closed leads to a clear error.</summary>
    [Fact]
    public void TestErrorMessages()
    {
        int attempts = 0;
        var notCreated = new TestFileSystem
        {
            OnCreate = _ => throw new IOException($"expected {++attempts}"),
        };
        using (FsCheckpointStateOutputStream stream = NewStream(4, 0, relativePaths: false, notCreated))
        {
            var exception = Assert.Throws<IOException>(() => stream.Write([1, 2, 3, 4, 5]));
            Assert.Equal("Could not open output stream for state backend", exception.Message);
            Assert.Equal("expected 10", exception.InnerException!.Message);
            Assert.Equal(10, notCreated.Created.Distinct().Count());
        }
        Assert.Empty(notCreated.Deleted);

        var file = new DiscardingStream { OnClose = () => throw new IOException("expected") };
        var notClosed = new TestFileSystem { OnCreate = _ => file, OnDelete = _ => true };
        using (FsCheckpointStateOutputStream stream = NewStream(4, 0, relativePaths: false, notClosed))
        {
            stream.WriteByte(1);
            var exception = Assert.Throws<IOException>(() => stream.CloseAndGetHandle());
            Assert.StartsWith(
                "Could not flush to file and close the file system output stream to "
                    + Assert.Single(notClosed.Created),
                exception.Message);
            Assert.Equal("expected", exception.InnerException!.Message);
            Assert.True(stream.IsClosed);
        }
    }

    /// <summary>Not in Java: whoever closes the stream does not get errors, since the file is not needed any
    /// more.</summary>
    [Fact]
    public void TestCloseDoesNotFail()
    {
        var file = new DiscardingStream { OnClose = () => throw new IOException("expected") };
        var fileSystem = new TestFileSystem
        {
            OnCreate = _ => file,
            OnDelete = _ => throw new IOException("expected"),
        };
        FsCheckpointStateOutputStream stream = NewStream(4, 0, relativePaths: false, fileSystem);
        stream.FlushToFile();
        stream.Dispose();
        Assert.True(stream.IsClosed);
        Assert.Equal(fileSystem.Created, fileSystem.Deleted);

        // the file is only deleted once
        stream.Dispose();
        Assert.Single(fileSystem.Deleted);
    }

    /// <summary>Not in Java: the file is written to the disk before it is used, and at any time on
    /// request.</summary>
    [Fact]
    public void TestSyncReachesFile()
    {
        var file = new DiscardingStream();
        var fileSystem = new TestFileSystem { OnCreate = _ => file };
        using FsCheckpointStateOutputStream stream = NewStream(4, 0, relativePaths: false, fileSystem);
        stream.FlushToFile();
        Assert.Equal(0, file.Syncs);
        stream.Sync();
        Assert.Equal(1, file.Syncs);
        stream.CloseAndGetHandle();
        Assert.Equal(2, file.Syncs);
    }

    /// <summary>Not in Java: the file can be written to the disk at any time, also if there is none
    /// yet.</summary>
    [Fact]
    public void TestSync()
    {
        using FsCheckpointStateOutputStream stream = NewStream(1024, 512, relativePaths: false);
        stream.Sync();
        stream.WriteByte(1);
        stream.Sync();
        stream.FlushToFile();
        stream.Sync();
        stream.WriteByte(2);
        IStreamStateHandle handle = stream.CloseAndGetHandle()!;
        ValidateBytesInStream(handle.OpenInputStream(), [1, 2]);
    }

    private static void ValidateBytesInStream(Stream stream, byte[] data)
    {
        using (stream)
        {
            var holder = new byte[data.Length];
            stream.ReadExactly(holder);
            Assert.Equal(-1, stream.ReadByte());
            Assert.True(data.AsSpan().SequenceEqual(holder));
        }
    }
}
