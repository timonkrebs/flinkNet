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

using FlinkNet.Api.Common;
using FlinkNet.Configuration;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Filesystem;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Tests.TestUtils;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Runtime.State.Storage;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the settings of <see cref="FileSystemCheckpointStorage"/> and
/// <see cref="JobManagerCheckpointStorage"/>. Java has none, except those of the loader.</summary>
public sealed class CheckpointStorageTest : IDisposable
{
    private readonly TemporaryFolder _temp = new();

    public void Dispose() => _temp.Dispose();

    // ------------------------------------------------------------------------
    //  files
    // ------------------------------------------------------------------------

    [Fact]
    public void TestFileSystemDefaults()
    {
        var storage = new FileSystemCheckpointStorage("file:///checkpoints");
        Assert.Equal(new Path("file:///checkpoints"), storage.CheckpointPath);
        Assert.Null(storage.SavepointPath);
        Assert.Equal(20 * 1024, storage.MinFileSizeThreshold);
        Assert.Equal(4096, storage.WriteBufferSize);

        // without a configuration, each job has a directory
        var jobId = new JobID();
        var access = (FsCheckpointStorageAccess)storage.CreateCheckpointStorage(jobId);
        Assert.Equal(new Path($"file:///checkpoints/{jobId}"), access.CheckpointsDirectory);
        Assert.True(access.SupportsHighlyAvailableStorage);
        Assert.False(access.HasDefaultSavepointLocation);
        Assert.Throws<ArgumentNullException>(() => storage.CreateCheckpointStorage(null!));
    }

    [Theory]
    [InlineData(-2, -1)]
    [InlineData((1024 * 1024) + 1, -1)]
    [InlineData(-1, -2)]
    public void TestFileSystemWithInvalidSizes(int threshold, int bufferSize) =>
        Assert.Throws<ArgumentException>(
            () => new FileSystemCheckpointStorage(new Path("file:///a"), threshold, bufferSize));

    /// <summary>Sizes of the program win over those of the configuration, also zero.</summary>
    [Theory]
    [InlineData(-1, -1, 100, 200)]
    [InlineData(0, -1, 0, 200)]
    [InlineData(300, -1, 300, 300)] // the buffer is not smaller than the threshold
    [InlineData(-1, 0, 100, 100)]
    [InlineData(0, 0, 0, 0)]
    [InlineData(1024 * 1024, -1, 1024 * 1024, 1024 * 1024)]
    [InlineData(-1, 1000, 100, 1000)]
    public void TestFileSystemSizes(
        int threshold, int bufferSize, int expectedThreshold, int expectedBufferSize)
    {
        var config = new Configuration();
        config.Set(CheckpointingOptions.FsSmallFileThreshold, new MemorySize(100));
        config.Set(CheckpointingOptions.FsWriteBufferSize, 200);
        FileSystemCheckpointStorage storage =
            new FileSystemCheckpointStorage(new Path("file:///a"), threshold, bufferSize).Configure(config);
        Assert.Equal(expectedThreshold, storage.MinFileSizeThreshold);
        Assert.Equal(expectedBufferSize, storage.WriteBufferSize);
    }

    /// <summary>A threshold that is too small or too large is ignored.</summary>
    [Theory]
    [InlineData(0, 0)]
    [InlineData(1024 * 1024, 1024 * 1024)]
    [InlineData((1024 * 1024) + 1, 20 * 1024)]
    public void TestFileSystemConfiguredThreshold(int configuredThreshold, int expectedThreshold)
    {
        var config = new Configuration();
        config.Set(CheckpointingOptions.FsSmallFileThreshold, new MemorySize(configuredThreshold));
        FileSystemCheckpointStorage storage =
            new FileSystemCheckpointStorage("file:///a").Configure(config);
        Assert.Equal(expectedThreshold, storage.MinFileSizeThreshold);
        Assert.Equal(Math.Max(4096, expectedThreshold), storage.WriteBufferSize);
    }

    [Fact]
    public void TestFileSystemEquality()
    {
        static FileSystemCheckpointStorage NewStorage(string path = "a", int threshold = 1, int buffer = 2) =>
            new(new Path("file:///" + path), threshold, buffer);

        Assert.Equal(NewStorage(), NewStorage());
        Assert.Equal(NewStorage().GetHashCode(), NewStorage().GetHashCode());
        Assert.NotEqual(NewStorage(path: "b"), NewStorage());
        Assert.NotEqual(NewStorage(threshold: 3), NewStorage());
        Assert.NotEqual(NewStorage(buffer: 3), NewStorage());
        Assert.False(NewStorage().Equals("a"));

        var config = new Configuration();
        config.Set(CheckpointingOptions.SavepointDirectory, "file:///savepoints");
        Assert.NotEqual(NewStorage().Configure(config), NewStorage());
        Assert.Equal(NewStorage().Configure(config), NewStorage().Configure(config));
    }

    // ------------------------------------------------------------------------
    //  memory
    // ------------------------------------------------------------------------

    [Fact]
    public void TestJobManagerDefaults()
    {
        var storage = new JobManagerCheckpointStorage();
        Assert.Null(storage.CheckpointPath);
        Assert.Null(storage.SavepointPath);
        Assert.Equal(5 * 1024 * 1024, storage.MaxStateSize);
        Assert.Equal(
            "JobManagerCheckpointStorage (checkpoints to JobManager) ( maxStateSize: 5242880)",
            storage.ToString());
        Assert.Throws<ArgumentException>(() => new JobManagerCheckpointStorage(0));
        Assert.Throws<ArgumentException>(() => new JobManagerCheckpointStorage(null, -1));

        // without a configuration, each job has a directory
        var jobId = new JobID();
        var access = (MemoryBackendCheckpointStorageAccess)new JobManagerCheckpointStorage("file:///a")
            .CreateCheckpointStorage(jobId);
        Assert.Equal(new Path($"file:///a/{jobId}"), access.CheckpointsDirectory);
        Assert.Equal(5 * 1024 * 1024, access.MaxStateSize);
    }

    // ------------------------------------------------------------------------
    //  both
    // ------------------------------------------------------------------------

    private static Path? GetCheckpointsDirectory(ICheckpointStorage storage, JobID jobId) =>
        storage.CreateCheckpointStorage(jobId) switch
        {
            FsCheckpointStorageAccess access => access.CheckpointsDirectory,
            MemoryBackendCheckpointStorageAccess access => access.CheckpointsDirectory,
            _ => null,
        };

    /// <summary>The directories come from the program or the configuration, and those of a job have its
    /// ID, unless this is disabled.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestDirectories(bool createSubDirectories)
    {
        var config = new Configuration();
        config.Set(CheckpointingOptions.CheckpointsDirectory, "file:///configured");
        config.Set(CheckpointingOptions.SavepointDirectory, "file:///savepoints");
        config.Set(CheckpointingOptions.CreateCheckpointSubDir, createSubDirectories);
        var jobId = new JobID();

        void Check(IConfigurableCheckpointStorage storage, string expected)
        {
            string directory = expected + (createSubDirectories ? "/" + jobId : "");
            Assert.Equal(new Path(directory), GetCheckpointsDirectory(storage.Configure(config), jobId));
            var access = (AbstractFsCheckpointStorageAccess)storage.Configure(config)
                .CreateCheckpointStorage(jobId);
            Assert.True(access.HasDefaultSavepointLocation);
            Assert.Equal(new Path("file:///savepoints"), access.DefaultSavepointDirectory);

            // the first configuration wins
            var other = new Configuration();
            other.Set(CheckpointingOptions.CheckpointsDirectory, "file:///other");
            other.Set(CheckpointingOptions.SavepointDirectory, "file:///other");
            other.Set(CheckpointingOptions.CreateCheckpointSubDir, !createSubDirectories);
            var configured = (IConfigurableCheckpointStorage)storage.Configure(config);
            Assert.Equal(new Path(directory), GetCheckpointsDirectory(configured.Configure(other), jobId));
        }

        Check(new FileSystemCheckpointStorage("file:///program"), "file:///program");
        Check(FileSystemCheckpointStorage.CreateFromConfig(config), "file:///configured");
        Check(new JobManagerCheckpointStorage("file:///program"), "file:///program");
        Check(new JobManagerCheckpointStorage(), "file:///configured");
        Check(JobManagerCheckpointStorage.CreateFromConfig(config), "file:///configured");
    }

    [Fact]
    public void TestInvalidDirectories()
    {
        foreach (Func<string, object> create in new Func<string, object>[]
        {
            path => new FileSystemCheckpointStorage(path),
            path => new JobManagerCheckpointStorage(path),
        })
        {
            var exception = Assert.Throws<ArgumentException>(() => create("/no/scheme"));
            Assert.StartsWith("The scheme (hdfs://, file://, etc) is null.", exception.Message);
            exception = Assert.Throws<ArgumentException>(() => create("file:///"));
            Assert.Equal("Cannot use the root directory for checkpoints.", exception.Message);
        }

        foreach (string directory in new[] { "/no/scheme", "file:///", "" })
        {
            foreach (ConfigOption<string> option in new[]
            {
                CheckpointingOptions.CheckpointsDirectory,
                CheckpointingOptions.SavepointDirectory,
            })
            {
                var config = new Configuration();
                config.Set(CheckpointingOptions.CheckpointsDirectory, "file:///checkpoints");
                config.Set(option, directory);
                Assert.Throws<IllegalConfigurationException>(
                    () => JobManagerCheckpointStorage.CreateFromConfig(config));
                Assert.Throws<IllegalConfigurationException>(
                    () => FileSystemCheckpointStorage.CreateFromConfig(config));
            }
        }
    }

    [Fact]
    public void TestResolveCheckpoint()
    {
        Path directory = _temp.NewPath();
        ICheckpointStorage storage = new FileSystemCheckpointStorage(directory.ToString());
        using CheckpointMetadataOutputStream stream = storage.CreateCheckpointStorage(new JobID())
            .InitializeLocationForCheckpoint(1)
            .CreateMetadataOutputStream();
        stream.WriteByte(7);
        ICompletedCheckpointStorageLocation completed = stream.CloseAndFinalizeCheckpoint();
        foreach (ICheckpointStorage other in new[] { storage, new JobManagerCheckpointStorage() })
        {
            ICompletedCheckpointStorageLocation resolved = other.ResolveCheckpoint(completed.ExternalPointer);
            Assert.Equal(completed.MetadataHandle, resolved.MetadataHandle);
            Assert.Equal(1, resolved.MetadataHandle.StateSize);
        }
    }
}
