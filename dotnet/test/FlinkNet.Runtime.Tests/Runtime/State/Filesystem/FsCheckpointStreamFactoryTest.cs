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
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Runtime.State.Filesystem;

/// <summary>Unit tests for the <see cref="FsCheckpointStreamFactory"/>. PORT NOTE: Java's tests of random
/// characters in paths ("entropy") come with the file systems that support them.</summary>
public sealed class FsCheckpointStreamFactoryTest : IDisposable
{
    private readonly TemporaryFolder _temp = new();
    private readonly string _exclusiveStateDir;
    private readonly string _sharedStateDir;

    public FsCheckpointStreamFactoryTest()
    {
        _exclusiveStateDir = _temp.NewFolder();
        _sharedStateDir = _temp.NewFolder();
    }

    public void Dispose() => _temp.Dispose();

    private FsCheckpointStreamFactory CreateFactory(
        int fileSizeThreshold, int bufferSize = 4096, FileSystem? fileSystem = null) =>
        new(
            fileSystem ?? LocalFileSystem.SharedInstance,
            TemporaryFolder.ToPath(_exclusiveStateDir),
            TemporaryFolder.ToPath(_sharedStateDir),
            fileSizeThreshold,
            bufferSize);

    [Fact]
    public void TestWriteFlushesIfAboveThreshold()
    {
        const int FileSizeThreshold = 100;

        // PORT NOTE: Java checks the size of the file, but the port's local file stream has a buffer of its
        // own
        var file = new DiscardingStream();
        var fileSystem = new TestFileSystem { OnCreate = _ => file, OnDelete = _ => true };
        using CheckpointStateOutputStream stream = CreateFactory(
            FileSizeThreshold, FileSizeThreshold, fileSystem)
            .CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive);
        stream.Write(new byte[FileSizeThreshold]);
        Assert.Single(fileSystem.Created);
        Assert.Equal(FileSizeThreshold, file.GetPos());

        stream.Write(new byte[FileSizeThreshold - 1]); // should buffer without flushing
        stream.WriteByte(127); // should buffer without flushing
        Assert.Equal(FileSizeThreshold, file.GetPos());
    }

    [Fact]
    public void TestExclusiveStateHasRelativePathHandles()
    {
        using CheckpointStateOutputStream stream =
            CreateFactory(0).CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive);
        stream.WriteByte(121);
        var handle = Assert.IsType<RelativeFileStateHandle>(stream.CloseAndGetHandle());
        Assert.Equal(TemporaryFolder.ToPath(_exclusiveStateDir), handle.FilePath.GetParent());
        Assert.Equal(handle.FilePath.GetName(), handle.RelativePath);
    }

    [Fact]
    public void TestSharedStateHasAbsolutePathHandles()
    {
        using CheckpointStateOutputStream stream =
            CreateFactory(0).CreateCheckpointStateOutputStream(CheckpointedStateScope.Shared);
        stream.WriteByte(0);
        var handle = Assert.IsType<FileStateHandle>(stream.CloseAndGetHandle());
        Assert.Equal(TemporaryFolder.ToPath(_sharedStateDir), handle.FilePath.GetParent());
    }

    [Theory]
    [InlineData(10, 10, 0)]
    [InlineData(10, 11, 1)]
    public void TestFlushAroundThreshold(int minFileSize, int bytesToFlush, int expectedFiles)
    {
        using CheckpointStateOutputStream stream =
            CreateFactory(minFileSize).CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive);
        stream.Write(new byte[bytesToFlush], 0, bytesToFlush);
        stream.Flush();
        Assert.Equal(expectedFiles, Directory.GetFiles(_exclusiveStateDir).Length);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInvalidSizes()
    {
        Assert.Throws<ArgumentException>(() => CreateFactory(-1));
        Assert.Throws<ArgumentException>(() => CreateFactory(0, -1));
        Assert.Throws<ArgumentException>(
            () => CreateFactory(FsCheckpointStreamFactory.MaxFileStateThreshold + 1));
        CreateFactory(FsCheckpointStreamFactory.MaxFileStateThreshold);
    }

    /// <summary>Not in Java: a buffer that is smaller than the threshold is enlarged, and the state of a task
    /// belongs to the shared state.</summary>
    [Fact]
    public void TestSizesAndDirectories()
    {
        FsCheckpointStreamFactory factory = CreateFactory(100, bufferSize: 10);
        using CheckpointStateOutputStream stream =
            factory.CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive);
        stream.Write(new byte[99]);
        stream.WriteByte(1);
        Assert.IsType<ByteStreamStateHandle>(stream.CloseAndGetHandle());

        Path exclusive = TemporaryFolder.ToPath(_exclusiveStateDir);
        Assert.Equal(exclusive, factory.GetTargetPath(CheckpointedStateScope.Exclusive));
        Assert.Equal(
            TemporaryFolder.ToPath(_sharedStateDir), factory.GetTargetPath(CheckpointedStateScope.Shared));
        Assert.Equal($"File Stream Factory @ {exclusive}", factory.ToString());
    }
}
