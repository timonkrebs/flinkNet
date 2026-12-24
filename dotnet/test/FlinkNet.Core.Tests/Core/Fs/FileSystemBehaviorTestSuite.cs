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
using FlinkNet.Util;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>
/// Common tests for the behavior of <see cref="FileSystem"/> methods.
/// </summary>
public abstract class FileSystemBehaviorTestSuite : IDisposable
{
    private static readonly Random Random = new();

    /// <summary>The file system to be tested.</summary>
    private readonly FileSystem _fs;

    /// <summary>The path in the file system under which tests will place their temporary files.</summary>
    private readonly Path _basePath;

    // ------------------------------------------------------------------------
    //  Init / Cleanup
    // ------------------------------------------------------------------------

    /// <param name="fs">The file system to be tested.</param>
    /// <param name="parentOfBasePath">The path under which this class creates a directory for its
    /// temporary files.</param>
    protected FileSystemBehaviorTestSuite(FileSystem fs, Path parentOfBasePath)
    {
        _fs = fs;
        _basePath = new Path(parentOfBasePath, RandomName());
        _fs.Mkdirs(_basePath);
    }

    public void Dispose() => _fs.Delete(_basePath, recursive: true);

    // ------------------------------------------------------------------------
    //  Suite of Tests
    // ------------------------------------------------------------------------

    // --- access and scheme

    [Fact]
    public void TestPathAndScheme()
    {
        Assert.Equal(_basePath.GetFileSystem().GetUri(), _fs.GetUri());
        Assert.Equal(_basePath.ToUri().Scheme, _fs.GetUri().Scheme);
    }

    [Fact]
    public void TestHomeDirScheme() =>
        Assert.Equal(_fs.GetUri().Scheme, _fs.GetHomeDirectory().ToUri().Scheme);

    [Fact]
    public void TestWorkDirScheme() =>
        Assert.Equal(_fs.GetUri().Scheme, _fs.GetWorkingDirectory().ToUri().Scheme);

    // --- exists

    [Fact]
    public void TestFileExists() => Assert.True(_fs.Exists(CreateRandomFileInDirectory(_basePath)));

    [Fact]
    public void TestFileDoesNotExist() => Assert.False(_fs.Exists(new Path(_basePath, RandomName())));

    // --- delete

    [Fact]
    public void TestExistingFileDeletion() =>
        TestSuccessfulDeletion(CreateRandomFileInDirectory(_basePath), recursionEnabled: false);

    [Fact]
    public void TestExistingFileRecursiveDeletion() =>
        TestSuccessfulDeletion(CreateRandomFileInDirectory(_basePath), recursionEnabled: true);

    [Fact]
    public void TestNotExistingFileDeletion() =>
        TestSuccessfulDeletion(new Path(_basePath, RandomName()), recursionEnabled: false);

    [Fact]
    public void TestNotExistingFileRecursiveDeletion() =>
        TestSuccessfulDeletion(new Path(_basePath, RandomName()), recursionEnabled: true);

    [Fact]
    public void TestExistingEmptyDirectoryDeletion()
    {
        var path = new Path(_basePath, RandomName());
        _fs.Mkdirs(path);
        TestSuccessfulDeletion(path, recursionEnabled: false);
    }

    [Fact]
    public void TestExistingEmptyDirectoryRecursiveDeletion()
    {
        var path = new Path(_basePath, RandomName());
        _fs.Mkdirs(path);
        TestSuccessfulDeletion(path, recursionEnabled: true);
    }

    private void TestSuccessfulDeletion(Path path, bool recursionEnabled)
    {
        _fs.Delete(path, recursionEnabled);
        Assert.False(_fs.Exists(path));
    }

    [Fact]
    public void TestExistingNonEmptyDirectoryDeletion()
    {
        var directoryPath = new Path(_basePath, RandomName());
        Path filePath = CreateRandomFileInDirectory(directoryPath);

        Assert.ThrowsAny<IOException>(() => _fs.Delete(directoryPath, recursive: false));
        Assert.True(_fs.Exists(directoryPath));
        Assert.True(_fs.Exists(filePath));
    }

    [Fact]
    public void TestExistingNonEmptyDirectoryRecursiveDeletion()
    {
        var directoryPath = new Path(_basePath, RandomName());
        Path filePath = CreateRandomFileInDirectory(directoryPath);

        TestSuccessfulDeletion(directoryPath, recursionEnabled: true);
        Assert.False(_fs.Exists(filePath));
    }

    [Fact]
    public void TestExistingNonEmptyDirectoryWithSubDirRecursiveDeletion()
    {
        var level1SubDirWithFile = new Path(_basePath, RandomName());
        Path fileInLevel1Subdir = CreateRandomFileInDirectory(level1SubDirWithFile);
        var level2SubDirWithFile = new Path(level1SubDirWithFile, RandomName());
        Path fileInLevel2Subdir = CreateRandomFileInDirectory(level2SubDirWithFile);

        TestSuccessfulDeletion(level1SubDirWithFile, recursionEnabled: true);
        Assert.False(_fs.Exists(fileInLevel1Subdir));
        Assert.False(_fs.Exists(level2SubDirWithFile));
        Assert.False(_fs.Exists(fileInLevel2Subdir));
    }

    // --- mkdirs
    //
    // PORT NOTE: Java skips parts of these tests for object stores, which the port does not have yet.

    [Fact]
    public void TestMkdirsReturnsTrueWhenCreatingDirectory()
    {
        var directory = new Path(_basePath, RandomName());
        Assert.True(_fs.Mkdirs(directory));
        Assert.True(_fs.Exists(directory));
    }

    [Fact]
    public void TestMkdirsRejectsNull() =>
        Assert.Throws<ArgumentNullException>(() => _fs.Mkdirs(null!));

    [Fact]
    public void TestMkdirsCreatesParentDirectories()
    {
        var directory = new Path(new Path(new Path(_basePath, RandomName()), RandomName()), RandomName());
        Assert.True(_fs.Mkdirs(directory));
        Assert.True(_fs.Exists(directory));
    }

    [Fact]
    public void TestMkdirsReturnsTrueForExistingDirectory()
    {
        var directory = new Path(_basePath, RandomName());

        // make sure the directory exists
        CreateRandomFileInDirectory(directory);

        Assert.True(_fs.Mkdirs(directory));
    }

    [Fact]
    public void TestMkdirsFailsForExistingFile()
    {
        Path file = CreateRandomFileInDirectory(_basePath);

        Assert.ThrowsAny<IOException>(() => _fs.Mkdirs(file));
        Assert.False(_fs.GetFileStatus(file).IsDir);
    }

    [Fact]
    public void TestMkdirsFailsWithExistingParentFile()
    {
        Path file = CreateRandomFileInDirectory(_basePath);

        Assert.ThrowsAny<IOException>(() => _fs.Mkdirs(new Path(file, RandomName())));
        Assert.False(_fs.GetFileStatus(file).IsDir);
    }

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    private static string RandomName() => StringUtils.GetRandomString(Random, 16, 16, 'a', 'z');

    private Path CreateRandomFileInDirectory(Path directory)
    {
        _fs.Mkdirs(directory);
        var filePath = new Path(directory, RandomName());
        using (FSDataOutputStream output = _fs.Create(filePath, FileSystem.WriteMode.NoOverwrite))
        {
            output.Write([1, 2, 3, 4, 5, 6, 7, 8]);
        }
        return filePath;
    }
}
