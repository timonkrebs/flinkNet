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
using FlinkNet.Runtime.State.Filesystem;
using FlinkNet.Tests.TestUtils;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Runtime.State.Filesystem;

/// <summary>Tests against checkpointing streams. PORT NOTE: Java's <c>FileBasedStateOutputStream</c>, which
/// this test checks as well, comes with local recovery.</summary>
public sealed class CheckpointStateOutputStreamTest : IDisposable
{
    private readonly TemporaryFolder _temp = new();

    public void Dispose() => _temp.Dispose();

    private static FsCheckpointMetadataOutputStream CreateTestStream(
        FileSystem fs, Path directory, string fileName) =>
        new(fs, new Path(directory, fileName), directory);

    /// <summary>Validates that even empty streams create a file and a file state handle.</summary>
    [Fact]
    public void TestEmptyState()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path folder = _temp.NewPath();
        var filePath = new Path(folder, "myFileName");
        FileStateHandle handle;
        using (FsCheckpointMetadataOutputStream stream = CreateTestStream(fs, folder, "myFileName"))
        {
            handle = stream.CloseAndFinalizeCheckpoint().MetadataHandle;
        }

        // must have created a handle
        Assert.Equal(filePath, handle.FilePath);
        Assert.True(fs.Exists(handle.FilePath));
        Assert.False(fs.GetFileStatus(filePath).IsDir);

        // the contents should be empty
        using FSDataInputStream input = handle.OpenInputStream();
        Assert.Equal(-1, input.ReadByte());
    }

    /// <summary>Simple write and read test.</summary>
    [Fact]
    public void TestWriteAndRead()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        var random = new Random(1);
        var data = new byte[1694523];
        random.NextBytes(data);

        // write the data (mixed single byte writes and array writes)
        FileStateHandle handle;
        using (FsCheckpointMetadataOutputStream stream = CreateTestStream(fs, _temp.NewPath(), "fooBarName"))
        {
            for (int i = 0; i < data.Length;)
            {
                if (random.Next(2) == 0)
                {
                    stream.WriteByte(data[i++]);
                }
                else
                {
                    int count = random.Next(Math.Min(data.Length - i, 32));
                    stream.Write(data, i, count);
                    i += count;
                }
            }

            handle = stream.CloseAndFinalizeCheckpoint().MetadataHandle;
        }

        // (1) stream from handle must hold the contents
        // (2) the pointer must point to a file with that contents
        foreach (FSDataInputStream stream in new[] { handle.OpenInputStream(), fs.Open(handle.FilePath) })
        {
            using (stream)
            {
                var buffer = new byte[data.Length];
                stream.ReadExactly(buffer);
                Assert.True(data.AsSpan().SequenceEqual(buffer));
                Assert.Equal(-1, stream.ReadByte());
            }
        }
    }

    /// <summary>Tests that the underlying stream file is deleted upon calling close.</summary>
    [Fact]
    public void TestCleanupWhenClosingStream()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path folder = _temp.NewPath();

        // write some test data and close the stream
        using (FsCheckpointMetadataOutputStream stream = CreateTestStream(
            fs, folder, "nonCreativeTestFileName"))
        {
            stream.Write(new byte[1000]);
        }

        Assert.False(fs.Exists(new Path(folder, "nonCreativeTestFileName")));
    }

    /// <summary>Tests that the underlying stream file is deleted if the closeAndGetHandle method
    /// fails.</summary>
    [Fact]
    public void TestCleanupWhenFailingCloseAndGetHandle()
    {
        Path folder = _temp.NewPath();
        var fileSystem = new TestFileSystem { OnCreate = path => new FailingCloseStream(path.GetPath()) };
        FsCheckpointMetadataOutputStream stream = CreateTestStream(fileSystem, folder, "test_name");
        stream.Write([1, 2, 3, 4, 5]);

        Assert.Throws<IOException>(stream.CloseAndFinalizeCheckpoint);
        Assert.Equal(new Path(folder, "test_name"), Assert.Single(fileSystem.Deleted));
    }

    /// <summary>
    /// This test validates that a close operation can happen even while a 'closeAndGetHandle()' call is in
    /// progress.
    ///
    /// <para>That behavior is essential for fast cancellation (concurrent cleanup).</para>
    /// </summary>
    [Fact]
    public void TestCloseDoesNotLock()
    {
        var file = new BlockerStream();
        var fileSystem = new TestFileSystem { OnCreate = _ => file };
        FsCheckpointMetadataOutputStream stream =
            CreateTestStream(fileSystem, _temp.NewPath(), "this-is-ignored-anyways.file");

        // that call should now block, because it accesses the position
        TestThread thread = TestThread.Start(() => stream.CloseAndFinalizeCheckpoint());
        file.Blocked.Wait();

        stream.Dispose();

        // the thread may or may not fail, that depends on the thread race
        // it is not important for this test, important is that the thread does not freeze/lock up
        try
        {
            thread.Sync();
        }
        catch (IOException)
        {
        }
    }

    /// <summary>A stream whose methods wait until it is closed.</summary>
    private sealed class BlockerStream : WriteOnlyStream
    {
        private readonly ManualResetEventSlim _closed = new();

        public ManualResetEventSlim Blocked { get; } = new();

        public override long GetPos() => throw Block();

        public override void Write(ReadOnlySpan<byte> buffer) => throw Block();

        public override void Flush() => throw Block();

        public override void Sync() => throw Block();

        protected override void Dispose(bool disposing) => _closed.Set();

        private IOException Block()
        {
            Blocked.Set();
            _closed.Wait();
            return new IOException("closed");
        }
    }
}
