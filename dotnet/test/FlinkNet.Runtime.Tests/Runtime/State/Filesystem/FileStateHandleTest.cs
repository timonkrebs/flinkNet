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

/// <summary>Tests for the <see cref="FileStateHandle"/>.</summary>
public class FileStateHandleTest
{
    /// <summary>Registers the file system under a name of its own, and returns the handle of a file in
    /// it.</summary>
    private static FileStateHandle NewHandle(TestFileSystem fileSystem, string path = "/path/with/parent")
    {
        string scheme = "handle-test-" + Guid.NewGuid().ToString("N");
        FileSystem.RegisterFileSystem(scheme, fileSystem);
        return new FileStateHandle(new Path(scheme + "://" + path), 42);
    }

    /// <summary>
    /// Tests that the file state handle does not attempt to check and clean up the parent directory. Doing
    /// directory contents checks and cleaning up the parent directory in the state handle disposal has
    /// previously led to excessive file system metadata requests, which especially on systems like Amazon S3
    /// is prohibitively expensive.
    /// </summary>
    [Fact]
    public void TestDisposeDoesNotDeleteParentDirectory()
    {
        var fileSystem = new TestFileSystem { OnDelete = _ => true, OnExists = _ => true };
        FileStateHandle handle = NewHandle(fileSystem);
        handle.DiscardState();
        Assert.Equal(handle.FilePath, Assert.Single(fileSystem.Deleted));
    }

    [Fact]
    public void TestDiscardStateForNonExistingFileWithoutAnErrorBeingExposedByTheFileSystem()
    {
        int existsCalls = 0;
        var fileSystem = new TestFileSystem { OnDelete = _ => true, OnExists = _ => ++existsCalls > 0 };
        NewHandle(fileSystem).DiscardState();

        // this call should be avoided because it might be quite expensive in object stores
        Assert.Equal(0, existsCalls);
    }

    [Fact]
    public void TestDiscardStateForNonExistingFileWithDeleteCallReturningFalse() =>
        NewHandle(new TestFileSystem { OnDelete = _ => false, OnExists = _ => false }).DiscardState();

    [Fact]
    public void TestDiscardStateForNonExistingFileWithDeleteCallFailing() =>
        NewHandle(
            new TestFileSystem { OnDelete = _ => throw new IOException("expected"), OnExists = _ => false })
            .DiscardState();

    [Fact]
    public void TestDiscardStateWithDeletionFailureThroughException()
    {
        var expected = new IOException("expected");
        FileStateHandle handle =
            NewHandle(new TestFileSystem { OnDelete = _ => throw expected, OnExists = _ => true });
        Assert.Same(expected, Assert.Throws<IOException>(handle.DiscardState).InnerException);
    }

    [Fact]
    public void TestDiscardStateWithDeletionFailureThroughReturnValue()
    {
        FileStateHandle handle = NewHandle(
            new TestFileSystem { OnDelete = _ => false, OnExists = _ => true });
        var exception = Assert.Throws<IOException>(handle.DiscardState);
        Assert.Equal(
            $"Unknown error caused the file '{handle.FilePath}' to not be deleted.", exception.Message);
        Assert.Null(exception.InnerException);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInvalidArguments()
    {
        Assert.Throws<ArgumentNullException>(() => new FileStateHandle(null!, 1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new FileStateHandle(new Path("/a"), -2));

        // the size is not known
        Assert.Equal(-1, new FileStateHandle(new Path("/a"), -1).StateSize);
    }

    [Theory]
    [InlineData("file:///home/test.txt", StateObjectLocation.LocalDisk)]
    [InlineData("/home/test.txt", StateObjectLocation.LocalDisk)]
    [InlineData("s3:///folder/test.txt", StateObjectLocation.Remote)]
    [InlineData("s3://bucket/test.txt", StateObjectLocation.Remote)]
    public void TestCollectSizeStats(string path, StateObjectLocation expectedLocation)
    {
        var collector = new StateObjectSizeStatsCollector();
        new FileStateHandle(new Path(path), 123).CollectSizeStats(collector);
        Assert.Equal(new Dictionary<StateObjectLocation, long> { [expectedLocation] = 123 }, collector.Stats);

        // Not in Java
        collector = new StateObjectSizeStatsCollector();
        new RelativeFileStateHandle(new Path(path), "test.txt", 123).CollectSizeStats(collector);
        Assert.Equal(new Dictionary<StateObjectLocation, long> { [expectedLocation] = 123 }, collector.Stats);
    }

    /// <summary>Not in Java: handles are compared by the path of the file.</summary>
    [Fact]
    public void TestEquality()
    {
        var handle = new FileStateHandle(new Path("/a/b"), 1);
        Assert.Equal(new FileStateHandle(new Path("/a/b"), 1), handle);
        Assert.Equal(new FileStateHandle(new Path("/a/b"), 1).GetHashCode(), handle.GetHashCode());
        Assert.NotEqual(new FileStateHandle(new Path("/a/c"), 1), handle);
        Assert.Equal(new PhysicalStateHandleID("/a/b"), handle.StreamStateHandleID);
        Assert.Equal(new Path("/a/b"), handle.MaybeGetPath());
        Assert.Null(handle.AsBytesIfInMemory());
        Assert.Equal("File State: /a/b [1 bytes]", handle.ToString());

        var relative = new RelativeFileStateHandle(new Path("/a/b"), "b", 1);
        Assert.Equal(new RelativeFileStateHandle(new Path("/a/b"), "b", 1), relative);
        Assert.Equal(
            new RelativeFileStateHandle(new Path("/a/b"), "b", 1).GetHashCode(), relative.GetHashCode());
        Assert.NotEqual(new RelativeFileStateHandle(new Path("/a/b"), "a/b", 1), relative);
        Assert.False(relative.Equals(handle));
        Assert.Throws<ArgumentOutOfRangeException>(() => new FileStateHandle(new Path("/a/b"), -2));
    }
}
