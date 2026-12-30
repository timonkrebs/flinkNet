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
using FlinkNet.Runtime.State.Filesystem;
using FlinkNet.Tests.TestUtils;
using Xunit;
using FSDataOutputStreamWrapper = FlinkNet.Runtime.State.Filesystem.FSDataOutputStreamWrapper;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Runtime.State.Filesystem;

/// <summary>Test for <see cref="FsCheckpointMetadataOutputStream"/>.</summary>
public sealed class FsCheckpointMetadataOutputStreamTest : IDisposable
{
    private readonly TemporaryFolder _temp = new();

    public void Dispose() => _temp.Dispose();

    /// <summary>Creates a file system with or without writers that only create the file at the end.</summary>
    private static TestFileSystem NewFileSystem(bool withRecoverableWriter) =>
        withRecoverableWriter
            ? new TestFileSystem { RecoverableWriter = () => new LocalRecoverableWriter() }
            : new TestFileSystem();

    private Path NewFilePath() => new(_temp.NewPath(), "metadata");

    private static FsCheckpointMetadataOutputStream CreateTestStream(Path path, FileSystem fileSystem)
    {
        var stream = new FsCheckpointMetadataOutputStream(fileSystem, path, new Path("fooBarName"));
        for (int i = 0; i < 100; i++)
        {
            stream.WriteByte(0x42);
        }

        return stream;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestFileExistence(bool withRecoverableWriter)
    {
        Path path = NewFilePath();
        TestFileSystem fileSystem = NewFileSystem(withRecoverableWriter);
        using FsCheckpointMetadataOutputStream stream = CreateTestStream(path, fileSystem);
        Assert.Equal(!withRecoverableWriter, fileSystem.Exists(path));

        FsCompletedCheckpointStorageLocation completed = stream.CloseAndFinalizeCheckpoint();
        Assert.True(fileSystem.Exists(path));
        Assert.Equal(100, completed.MetadataHandle.StateSize);
        Assert.Equal(100, new FileInfo(path.GetPath()).Length);

        // Not in Java: closing the stream afterwards keeps the file
        Assert.True(stream.IsClosed);
        stream.Dispose();
        Assert.True(fileSystem.Exists(path));
        Assert.Throws<IOException>(stream.CloseAndFinalizeCheckpoint);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestCleanupWhenClosed(bool withRecoverableWriter)
    {
        Path path = NewFilePath();
        TestFileSystem fileSystem = NewFileSystem(withRecoverableWriter);
        CreateTestStream(path, fileSystem).Dispose();
        Assert.False(fileSystem.Exists(path));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestCleanupWhenCommitFailed(bool withRecoverableWriter)
    {
        Path path = NewFilePath();
        var fileSystem = new TestFileSystem
        {
            OnCreate = p => new FailingCloseStream(p.GetPath()),
            RecoverableWriter = withRecoverableWriter ? () => new FailingRecoverableWriter() : null,
        };

        FsCheckpointMetadataOutputStream stream = CreateTestStream(path, fileSystem);
        Assert.Throws<IOException>(stream.CloseAndFinalizeCheckpoint);
        Assert.False(fileSystem.Exists(path));
    }

    /// <summary>Not in Java: the calls reach the file, and closing the stream does not fail.</summary>
    [Fact]
    public void TestFlushSyncAndClose()
    {
        var file = new DiscardingStream { OnClose = () => throw new IOException("expected") };
        var fileSystem = new TestFileSystem { OnCreate = _ => file, OnDelete = _ => true };
        FsCheckpointMetadataOutputStream stream = CreateTestStream(NewFilePath(), fileSystem);
        stream.Write([1, 2, 3]);
        Assert.Equal(103, stream.GetPos());
        Assert.Equal(103, file.GetPos());
        stream.Flush();
        Assert.Equal((1, 0), (file.Flushes, file.Syncs));
        stream.Sync();
        Assert.Equal(1, file.Syncs);

        stream.Dispose();
        Assert.True(stream.IsClosed);
        Assert.True(file.IsClosed);
        stream.Dispose();
        Assert.Throws<IOException>(stream.CloseAndFinalizeCheckpoint);
    }

    /// <summary>Not in Java: the error says which file it is about, and has the reason. If the file can't be
    /// deleted either, this does not hide the reason.</summary>
    [Fact]
    public void TestErrorMessage()
    {
        Path path = NewFilePath();
        var fileSystem = new TestFileSystem
        {
            OnCreate = p => new FailingCloseStream(p.GetPath()),
            OnDelete = _ => throw new IOException("not expected"),
        };
        FsCheckpointMetadataOutputStream stream = CreateTestStream(path, fileSystem);
        var exception = Assert.Throws<IOException>(stream.CloseAndFinalizeCheckpoint);
        Assert.StartsWith(
            $"Could not flush and close the file system output stream to {path}", exception.Message);
        Assert.Equal("expected", exception.InnerException!.Message);
        Assert.Equal(path, Assert.Single(fileSystem.Deleted));
        Assert.True(stream.IsClosed);
    }

    /// <summary>Not in Java: an existing file is not overwritten.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestExistingFile(bool withRecoverableWriter)
    {
        Path path = NewFilePath();
        TestFileSystem fileSystem = NewFileSystem(withRecoverableWriter);
        CreateTestStream(path, fileSystem).CloseAndFinalizeCheckpoint();
        var exception = Assert.Throws<IOException>(() => CreateTestStream(path, fileSystem));
        Assert.Equal($"Target file {path} already exists.", exception.Message);
        Assert.Equal(100, new FileInfo(path.GetPath()).Length);
    }

    /// <summary>Not in Java: a stream is only closed once, whichever way.</summary>
    [Fact]
    public void TestWrapperIsClosedOnce()
    {
        int closed = 0;
        var fileSystem = new TestFileSystem
        {
            OnCreate = _ => new DiscardingStream { OnClose = () => closed++ },
        };
        var wrapper = new FSDataOutputStreamWrapper(fileSystem, NewFilePath());
        wrapper.Close();
        wrapper.Close();
        Assert.Equal(1, closed);
        Assert.Throws<IOException>(wrapper.CloseForCommit);

        wrapper = new FSDataOutputStreamWrapper(fileSystem, NewFilePath());
        wrapper.CloseForCommit();
        wrapper.Close();
        Assert.Equal(2, closed);
    }

    /// <summary>A writer whose streams can't be closed.</summary>
    private sealed class FailingRecoverableWriter : IRecoverableWriter
    {
        private readonly LocalRecoverableWriter _writer = new();

        public bool RequiresCleanupOfRecoverableState => _writer.RequiresCleanupOfRecoverableState;

        public FlinkNet.Core.Io.ISimpleVersionedSerializer<IRecoverableWriter.ICommitRecoverable>
            CommitRecoverableSerializer => _writer.CommitRecoverableSerializer;

        public FlinkNet.Core.Io.ISimpleVersionedSerializer<IRecoverableWriter.IResumeRecoverable>
            ResumeRecoverableSerializer => _writer.ResumeRecoverableSerializer;

        public bool SupportsResume => _writer.SupportsResume;

        public RecoverableFsDataOutputStream Open(Path path) =>
            new FailingRecoverableStream(
                path.GetPath(), LocalRecoverableWriter.GenerateStagingTempFilePath(path.GetPath()));

        public RecoverableFsDataOutputStream Recover(IRecoverableWriter.IResumeRecoverable resumable) =>
            _writer.Recover(resumable);

        public bool CleanupRecoverableState(IRecoverableWriter.IResumeRecoverable resumable) =>
            _writer.CleanupRecoverableState(resumable);

        public RecoverableFsDataOutputStream.ICommitter RecoverForCommit(
            IRecoverableWriter.ICommitRecoverable resumable) => _writer.RecoverForCommit(resumable);
    }

    private sealed class FailingRecoverableStream(string targetFile, string tempFile)
        : LocalRecoverableFsDataOutputStream(targetFile, tempFile)
    {
        protected override void Dispose(bool disposing)
        {
            base.Dispose(disposing);
            if (disposing)
            {
                throw new IOException("expected");
            }
        }
    }
}
