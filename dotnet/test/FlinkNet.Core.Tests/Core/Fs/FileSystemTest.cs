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
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>Tests for the <see cref="FileSystem"/> base class.</summary>
public class FileSystemTest
{
    /// <summary>PORT NOTE: Java also tests the relative URI <c>file:test/test</c>, which neither Java's nor
    /// the port's <see cref="Path"/> accepts. The port always finds a file system through a path.</summary>
    [Theory]
    [InlineData("file:///test/test")]
    [InlineData("file:/test/test")]
    [InlineData("/test/test")]
    [InlineData("test/test")]
    public void TestGet(string path)
    {
        Assert.Same(FileSystem.GetLocalFileSystem(), FileSystem.Get(new Path(path)));
        Assert.Same(FileSystem.GetLocalFileSystem(), new Path(path).GetFileSystem());
    }

    /// <summary>A local URI carrying an authority ("file://tmp/out", missing a slash) must be rejected with a
    /// hint instead of silently operating on the wrong path.</summary>
    [Theory]
    [InlineData("file://test/dir")]
    [InlineData("//test/dir")]
    public void TestGetRejectsLocalUriWithAuthority(string path)
    {
        IOException e = Assert.Throws<IOException>(() => FileSystem.Get(new Path(path)));
        Assert.StartsWith("Found local file path with authority 'test'", e.Message);
        Assert.Contains("file:///test/dir", e.Message);
    }

    [Fact]
    public void TestUnsupportedFS()
    {
        UnsupportedFileSystemSchemeException e = Assert.Throws<UnsupportedFileSystemSchemeException>(
            () => FileSystem.Get(new Path("unknownfs://authority/")));
        Assert.Contains("Could not find a file system implementation for scheme 'unknownfs'", e.Message);
    }

    /// <summary>There is no Java counterpart. A file system without settings ignores them.</summary>
    [Fact]
    public void TestCreateRecoverableWriter()
    {
        var settings = new Dictionary<string, string> { ["key"] = "value" };
        FileSystem local = FileSystem.GetLocalFileSystem();
        Assert.IsType<LocalRecoverableWriter>(local.CreateRecoverableWriter());
        Assert.IsType<LocalRecoverableWriter>(local.CreateRecoverableWriter(settings));

        // this method is optional
        var other = new TestFileSystem();
        var e = Assert.Throws<NotSupportedException>(() => other.CreateRecoverableWriter());
        Assert.Equal("This file system does not support recoverable writers.", e.Message);
        Assert.Throws<NotSupportedException>(() => other.CreateRecoverableWriter(settings));
    }

    /// <summary>Only has the methods that every file system must have.</summary>
    private sealed class TestFileSystem : FileSystem
    {
        public override bool IsDistributedFS => throw new NotImplementedException();

        public override Path GetWorkingDirectory() => throw new NotImplementedException();

        public override Path GetHomeDirectory() => throw new NotImplementedException();

        public override PathUri GetUri() => throw new NotImplementedException();

        public override IFileStatus GetFileStatus(Path f) => throw new NotImplementedException();

        public override IBlockLocation[] GetFileBlockLocations(IFileStatus file, long start, long len) =>
            throw new NotImplementedException();

        public override FSDataInputStream Open(Path f) => throw new NotImplementedException();

        public override IFileStatus[]? ListStatus(Path f) => throw new NotImplementedException();

        public override bool Delete(Path f, bool recursive) => throw new NotImplementedException();

        public override bool Mkdirs(Path f) => throw new NotImplementedException();

        public override FSDataOutputStream Create(Path f, WriteMode overwriteMode) =>
            throw new NotImplementedException();

        public override bool Rename(Path src, Path dst) => throw new NotImplementedException();
    }
}
