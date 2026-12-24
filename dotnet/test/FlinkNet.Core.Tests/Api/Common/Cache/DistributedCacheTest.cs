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

using FlinkNet.Api.Common.Cache;
using FlinkNet.Api.Tuples;
using FlinkNet.Configuration;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Fs.Local;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Api.Common.Cache;

using Configuration = FlinkNet.Configuration.Configuration;
using DistributedCacheEntry = FlinkNet.Api.Common.Cache.DistributedCache.DistributedCacheEntry;

public sealed class DistributedCacheTest : IDisposable
{
    private readonly DirectoryInfo _tempDir = Directory.CreateTempSubdirectory();

    public void Dispose() => _tempDir.Delete(recursive: true);

    [Fact]
    public void TestParseCachedFilesFromStringAndBack()
    {
        string[] cachedFilesStringList =
        [
            "{path: /path/to/file1, name: file1, executable: 'true'}",
            "{path: /path/to/file2, name: file2, executable: 'false'}",
        ];

        Tuple2<string, DistributedCacheEntry>[] cachedFilesList =
        [
            Tuple2.Of("file1", new DistributedCacheEntry("/path/to/file1", true)),
            Tuple2.Of("file2", new DistributedCacheEntry("/path/to/file2", false)),
        ];

        Assert.Equal(cachedFilesList, DistributedCache.ParseCachedFilesFromString(cachedFilesStringList));
        Assert.Equal(cachedFilesStringList, DistributedCache.ParseStringFromCachedFiles(cachedFilesList));
    }

    /// <summary>From Java's <c>StreamExecutionEnvironmentComplexConfigurationTest</c>.</summary>
    [Fact]
    public void TestLoadingCachedFilesFromConfiguration()
    {
        var configuration = new Configuration();
        configuration.SetString(
            "pipeline.cached-files",
            "name:file1,path:/tmp1,executable:true;"
                + "name:file2,path:/tmp2;"
                + "name:file3,path:'oss://bucket/file1'");

        Assert.Equal(
            [
                Tuple2.Of("file1", new DistributedCacheEntry("/tmp1", true)),
                Tuple2.Of("file2", new DistributedCacheEntry("/tmp2", false)),
                Tuple2.Of("file3", new DistributedCacheEntry("oss://bucket/file1", false)),
            ],
            DistributedCache.ParseCachedFilesFromString(configuration.Get(PipelineOptions.CachedFiles)!));
    }

    [Theory]
    [InlineData("TRUE", true)]
    [InlineData("yes", false)]
    [InlineData("1", false)]
    public void TestParseExecutable(string executable, bool expected)
    {
        IList<Tuple2<string, DistributedCacheEntry>> files =
            DistributedCache.ParseCachedFilesFromString(["name:n,path:/p,executable:" + executable]);

        Assert.Equal(expected, Assert.Single(files).F1!.IsExecutable);
    }

    [Theory]
    [InlineData("path:/tmp1", "name")]
    [InlineData("name:file1", "path")]
    public void TestParseIncompleteFile(string file, string missing)
    {
        var e = Assert.Throws<ArgumentException>(() => DistributedCache.ParseCachedFilesFromString([file]));

        Assert.Equal("The cached file '" + file + "' has no " + missing + ".", e.Message);
    }

    // ------------------------------------------------------------------------

    [Fact]
    public void TestEntry()
    {
        var entry = new DistributedCacheEntry("/a", true);
        Assert.Equal("/a", entry.FilePath);
        Assert.True(entry.IsExecutable);
        Assert.False(entry.IsZipped);
        Assert.Null(entry.BlobKey);
        Assert.Equal(
            "DistributedCacheEntry{filePath='/a', isExecutable=true, isZipped=false, blobKey=null}",
            entry.ToString());

        var zipped = new DistributedCacheEntry("/a", false, true);
        Assert.False(zipped.IsExecutable);
        Assert.True(zipped.IsZipped);
        Assert.Throws<ArgumentNullException>("filePath", () => new DistributedCacheEntry(null!, true));
    }

    [Fact]
    public void TestEntryEquality()
    {
        DistributedCacheEntry[] different =
        [
            new("/a", true),
            new("/b", true),
            new("/a", false),
            new("/a", true, true),
            new("/a", true, [1, 2]),
            new("/a", true, [1, 3]),
            new("/a", true, []),
        ];

        foreach (DistributedCacheEntry entry in different)
        {
            var copy = new DistributedCacheEntry(
                entry.FilePath, entry.IsExecutable, (byte[]?)entry.BlobKey?.Clone(), entry.IsZipped);
            Assert.Equal(entry, Assert.Single(different, copy.Equals));
            Assert.Equal(entry.GetHashCode(), copy.GetHashCode());
        }
        Assert.False(different[0].Equals(new OtherEntry("/a", true)));
        Assert.False(different[0].Equals(null));
    }

    private sealed class OtherEntry(string filePath, bool isExecutable)
        : DistributedCacheEntry(filePath, isExecutable);

    // ------------------------------------------------------------------------

    [Fact]
    public void TestWriteAndReadFileInfo()
    {
        var file = new DistributedCacheEntry("/a", true, [1, 2]);
        var directory = new DistributedCacheEntry("hdfs:///b", false, true);
        var conf = new Configuration();
        Assert.Empty(DistributedCache.ReadFileInfoFromConfig(conf));

        DistributedCache.WriteFileInfoToConfig("file", file, conf);
        DistributedCache.WriteFileInfoToConfig("directory", directory, conf);

        Assert.Equal(
            new Dictionary<string, DistributedCacheEntry> { ["file"] = file, ["directory"] = directory },
            DistributedCache.ReadFileInfoFromConfig(conf));
        // the same keys as in Java
        Assert.Equal(
            new SortedSet<string>
            {
                "DISTRIBUTED_CACHE_FILE_NUM",
                "DISTRIBUTED_CACHE_FILE_NAME_1", "DISTRIBUTED_CACHE_FILE_NAME_2",
                "DISTRIBUTED_CACHE_FILE_PATH_1", "DISTRIBUTED_CACHE_FILE_PATH_2",
                "DISTRIBUTED_CACHE_FILE_EXE_1", "DISTRIBUTED_CACHE_FILE_EXE_2",
                "DISTRIBUTED_CACHE_FILE_DIR_1", "DISTRIBUTED_CACHE_FILE_DIR_2",
                "DISTRIBUTED_CACHE_FILE_BLOB_KEY_1",
            },
            new SortedSet<string>(conf.KeySet()));
    }

    [Fact]
    public void TestWriteLocalFileInfo()
    {
        string file = System.IO.Path.Combine(_tempDir.FullName, "file");
        File.WriteAllText(file, "");
        // Windows has no permission to execute a file
        bool isExecutable = OperatingSystem.IsWindows();

        AssertWritten(isExecutable, false, file);
        AssertWritten(true, true, _tempDir.FullName);
        AssertWritten(false, false, file + "2");
        AssertWritten(false, false, "file://" + _tempDir.FullName);
        AssertWritten(false, false, "");

        if (!OperatingSystem.IsWindows())
        {
            File.CreateSymbolicLink(file + "-link", file);
            File.CreateSymbolicLink(file + "-broken", file + "2");
            AssertWritten(false, false, file + "-link");
            AssertWritten(false, false, file + "-broken");

            foreach (UnixFileMode mode in new[]
                { UnixFileMode.UserExecute, UnixFileMode.GroupExecute, UnixFileMode.OtherExecute })
            {
                File.SetUnixFileMode(file, UnixFileMode.UserRead | UnixFileMode.UserWrite | mode);
                AssertWritten(true, false, file);
                AssertWritten(true, false, file + "-link");
            }
        }

        static void AssertWritten(bool isExecutable, bool isDirectory, string path)
        {
            var conf = new Configuration();
            DistributedCache.WriteFileInfoToConfig("n", new DistributedCacheEntry(path, false), conf);
            Assert.Equal(
                new DistributedCacheEntry(path, isExecutable, isDirectory),
                DistributedCache.ReadFileInfoFromConfig(conf)["n"]);
        }
    }

    // ------------------------------------------------------------------------

    [Fact]
    public async Task TestGetFile()
    {
        string file = System.IO.Path.Combine(_tempDir.FullName, "with space%20.txt");
        await File.WriteAllTextAsync(file, "content");
        var copy = new TaskCompletionSource<Path>();
        var cache = new DistributedCache(new Dictionary<string, Task<Path>>
        {
            ["file"] = Task.FromResult(Path.FromLocalFile(new FileInfo(file))),
            ["directory"] = Task.FromResult(new Path(_tempDir.FullName)),
            ["slow"] = copy.Task,
        });

        Assert.Equal("content", await File.ReadAllTextAsync(cache.GetFile("file").FullName));
        Assert.Equal(_tempDir.FullName, cache.GetFile("directory").FullName);

        Task<FileInfo> waiting = Task.Run(() => cache.GetFile("slow"));
        await Task.Delay(20);
        Assert.False(waiting.IsCompleted);
        copy.SetResult(new Path("/copied"));
        Assert.Equal(System.IO.Path.GetFullPath("/copied"), (await waiting).FullName);
    }

    [Fact]
    public void TestGetFileErrors()
    {
        FileSystem.RegisterFileSystem("cache-test", LocalFileSystem.SharedInstance);
        var error = new InvalidOperationException("connection lost");
        var cache = new DistributedCache(new Dictionary<string, Task<Path>>
        {
            ["failed"] = Task.FromException<Path>(error),
            ["cancelled"] = Task.FromCanceled<Path>(new CancellationToken(true)),
            ["unknown"] = Task.FromResult(new Path("unknown:///a")),
            ["remote"] = Task.FromResult(new Path("cache-test:///a")),
        });

        Assert.Throws<ArgumentNullException>("name", () => cache.GetFile(null!));
        Assert.Equal(
            "File with name 'x' is not available. Did you forget to register the file?",
            Assert.Throws<ArgumentException>(() => cache.GetFile("x")).Message);

        var e = Assert.Throws<IOException>(() => cache.GetFile("failed"));
        Assert.Equal("An error occurred while copying the file.", e.Message);
        Assert.Same(error, e.InnerException);

        Assert.IsType<TaskCanceledException>(AssertOtherError("cancelled"));
        Assert.IsType<UnsupportedFileSystemSchemeException>(AssertOtherError("unknown"));
        Assert.Equal("The path cache-test:/a is not local.", AssertOtherError("remote").Message);

        Exception AssertOtherError(string name)
        {
            var e = Assert.Throws<IOException>(() => cache.GetFile(name));
            Assert.Equal(
                "Error while getting the file registered under '" + name + "' from the distributed cache",
                e.Message);
            return e.InnerException!;
        }
    }
}
