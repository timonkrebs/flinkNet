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
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Runtime.State;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>This test validates that checkpoint storage is properly loaded from configuration.</summary>
public sealed class CheckpointStorageLoaderTest : IDisposable
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(CheckpointStorageLoaderTest));

    private readonly TemporaryFolder _temp = new();

    public void Dispose() => _temp.Dispose();

    private static ICheckpointStorage Load(
        ICheckpointStorage? fromApplication = null,
        IStateBackend? stateBackend = null,
        Configuration? jobConfig = null,
        Configuration? clusterConfig = null) =>
        CheckpointStorageLoader.Load(
            fromApplication,
            stateBackend ?? new ModernStateBackend(),
            jobConfig ?? new Configuration(),
            clusterConfig ?? new Configuration(),
            Log);

    [Fact]
    public void TestNoCheckpointStorageDefined() =>
        Assert.Null(CheckpointStorageLoader.FromConfig(new Configuration(), null));

    [Fact]
    public void TestLegacyStateBackendTakesPrecedence()
    {
        var legacy = new LegacyStateBackend();
        Assert.Same(legacy, Load(new MockStorage(), legacy));
    }

    [Fact]
    public void TestModernStateBackendDoesNotTakePrecedence()
    {
        var storage = new MockStorage();
        Assert.Same(storage, Load(storage, new ModernStateBackend()));
    }

    [Fact]
    public void TestLoadingFromFactory()
    {
        var jobConfig = new Configuration();
        var clusterConfig = new Configuration();
        jobConfig.Set(CheckpointingOptions.CheckpointStorage, typeof(WorkingFactory).AssemblyQualifiedName!);
        clusterConfig.Set(CheckpointingOptions.CheckpointStorage, "jobmanager");

        Assert.IsType<MockStorage>(Load(jobConfig: jobConfig, clusterConfig: clusterConfig));
        Assert.IsType<JobManagerCheckpointStorage>(Load(clusterConfig: clusterConfig));

        // Not in Java: the short name of the assembly is enough
        jobConfig.Set(
            CheckpointingOptions.CheckpointStorage,
            typeof(WorkingFactory).FullName + ", FlinkNet.Runtime.Tests");
        Assert.IsType<MockStorage>(Load(jobConfig: jobConfig, clusterConfig: clusterConfig));
    }

    [Fact]
    public void TestDefaultCheckpointStorage()
    {
        Assert.IsType<JobManagerCheckpointStorage>(Load());

        var jobConfig = new Configuration();
        var clusterConfig = new Configuration();
        Path jobDirectory = _temp.NewPath();
        Path clusterDirectory = _temp.NewPath();
        jobConfig.Set(CheckpointingOptions.CheckpointsDirectory, jobDirectory.ToString());
        clusterConfig.Set(CheckpointingOptions.CheckpointsDirectory, clusterDirectory.ToString());

        ICheckpointStorage storage = Load(jobConfig: jobConfig, clusterConfig: clusterConfig);
        Assert.Equal(jobDirectory, Assert.IsType<FileSystemCheckpointStorage>(storage).CheckpointPath);
        storage = Load(clusterConfig: clusterConfig);
        Assert.Equal(clusterDirectory, Assert.IsType<FileSystemCheckpointStorage>(storage).CheckpointPath);
    }

    [Fact]
    public void TestLoadingFails()
    {
        var config = new Configuration();
        config.Set(CheckpointingOptions.CheckpointStorage, "does.not.exist");
        var exception = Assert.Throws<DynamicCodeLoadingException>(() => Load(clusterConfig: config));
        Assert.Contains("does.not.exist", exception.Message);

        // try a class that is not a factory
        config.Set(CheckpointingOptions.CheckpointStorage, typeof(Configuration).AssemblyQualifiedName!);
        exception = Assert.Throws<DynamicCodeLoadingException>(() => Load(clusterConfig: config));
        Assert.Contains("is not a valid checkpoint storage factory", exception.Message);

        // try a factory that fails
        config.Set(CheckpointingOptions.CheckpointStorage, typeof(FailingFactory).AssemblyQualifiedName!);
        Assert.Throws<IllegalConfigurationException>(() => Load(clusterConfig: config));
    }

    // ------------------------------------------------------------------------
    //  Job Manager Checkpoint Storage
    // ------------------------------------------------------------------------

    /// <summary>Validates loading a job manager checkpoint storage from the cluster configuration.</summary>
    [Fact]
    public void TestLoadJobManagerStorageNoParameters()
    {
        // we configure with the explicit string to guard against config-breaking changes of the name
        var config = new Configuration();
        config.Set(CheckpointingOptions.CheckpointStorage, "jobmanager");
        Assert.IsType<JobManagerCheckpointStorage>(CheckpointStorageLoader.FromConfig(config, null));
    }

    /// <summary>Validates loading a job manager checkpoint storage with additional parameters from the
    /// cluster configuration.</summary>
    [Fact]
    public void TestLoadJobManagerStorageWithParameters()
    {
        Path savepointDir = _temp.NewPath();
        var config = new Configuration();
        config.Set(CheckpointingOptions.CheckpointStorage, "jobmanager");
        config.Set(CheckpointingOptions.SavepointDirectory, savepointDir.ToString());

        var storage = Assert.IsType<JobManagerCheckpointStorage>(
            CheckpointStorageLoader.FromConfig(config, null));
        Assert.Equal(savepointDir, storage.SavepointPath);
    }

    /// <summary>Validates taking the application-defined job manager checkpoint storage and adding additional
    /// parameters from the cluster configuration.</summary>
    [Fact]
    public void TestConfigureJobManagerStorage()
    {
        Path savepointDir = _temp.NewPath();
        const int MaxSize = 100;

        var config = new Configuration();
        // check that this is not accidentally picked up
        config.Set(CheckpointingOptions.CheckpointStorage, "filesystem");
        config.Set(CheckpointingOptions.SavepointDirectory, savepointDir.ToString());

        var storage = Assert.IsType<JobManagerCheckpointStorage>(
            Load(new JobManagerCheckpointStorage(MaxSize), clusterConfig: config));
        Assert.Equal(savepointDir, storage.SavepointPath);
        Assert.Equal(MaxSize, storage.MaxStateSize);
    }

    /// <summary>Tests that cluster parameters take precedence over job configurations.</summary>
    [Fact]
    public void TestConfigureJobManagerStorageWithParameters()
    {
        Path clusterDirectory = _temp.NewPath();
        var clusterConfig = new Configuration();
        var jobConfig = new Configuration();
        clusterConfig.Set(CheckpointingOptions.SavepointDirectory, clusterDirectory.ToString());
        jobConfig.Set(CheckpointingOptions.SavepointDirectory, _temp.NewPath().ToString());

        var storage = Assert.IsType<JobManagerCheckpointStorage>(
            Load(new JobManagerCheckpointStorage(), jobConfig: jobConfig, clusterConfig: clusterConfig));
        Assert.Equal(clusterDirectory, storage.SavepointPath);
    }

    // ------------------------------------------------------------------------
    //  File System Checkpoint Storage
    // ------------------------------------------------------------------------

    /// <summary>Validates loading a file system checkpoint storage with additional parameters from the
    /// cluster configuration.</summary>
    [Fact]
    public void TestLoadFileSystemCheckpointStorage()
    {
        Path checkpointDir = _temp.NewPath();
        Path savepointDir = _temp.NewPath();
        MemorySize threshold = MemorySize.Parse("900kb");

        var config = new Configuration();
        config.Set(CheckpointingOptions.CheckpointStorage, "filesystem");
        config.Set(CheckpointingOptions.CheckpointsDirectory, checkpointDir.ToString());
        config.Set(CheckpointingOptions.SavepointDirectory, savepointDir.ToString());
        config.Set(CheckpointingOptions.FsSmallFileThreshold, threshold);
        config.Set(CheckpointingOptions.FsWriteBufferSize, 1024);

        var storage = Assert.IsType<FileSystemCheckpointStorage>(
            CheckpointStorageLoader.FromConfig(config, null));
        Assert.Equal(checkpointDir, storage.CheckpointPath);
        Assert.Equal(savepointDir, storage.SavepointPath);
        Assert.Equal(threshold.Bytes, storage.MinFileSizeThreshold);
        Assert.Equal(threshold.Bytes, storage.WriteBufferSize);
    }

    /// <summary>Validates taking the application-defined file system state backend and adding with additional
    /// parameters from the cluster configuration, but giving precedence to application-defined parameters
    /// over configuration-defined parameters.</summary>
    [Fact]
    public void TestLoadFileSystemCheckpointStorageMixed()
    {
        Path appCheckpointDir = _temp.NewPath();
        Path savepointDir = _temp.NewPath();
        const int Threshold = 1000000;
        const int WriteBufferSize = 4000000;

        var config = new Configuration();
        config.Set(CheckpointingOptions.SavepointDirectory, savepointDir.ToString());

        // these should not be picked up
        config.Set(CheckpointingOptions.CheckpointStorage, "jobmanager");
        config.Set(CheckpointingOptions.CheckpointsDirectory, _temp.NewPath().ToString());
        config.Set(CheckpointingOptions.FsSmallFileThreshold, MemorySize.Parse("20"));
        config.Set(CheckpointingOptions.FsWriteBufferSize, 3000000);

        var storage = Assert.IsType<FileSystemCheckpointStorage>(
            Load(
                new FileSystemCheckpointStorage(appCheckpointDir, Threshold, WriteBufferSize),
                clusterConfig: config));
        Assert.Equal(appCheckpointDir, storage.CheckpointPath);
        Assert.Equal(savepointDir, storage.SavepointPath);
        Assert.Equal(Threshold, storage.MinFileSizeThreshold);
        Assert.Equal(WriteBufferSize, storage.WriteBufferSize);
    }

    /// <summary>Not in Java: a threshold that is too large is ignored.</summary>
    [Fact]
    public void TestInvalidThreshold()
    {
        var config = new Configuration();
        config.Set(CheckpointingOptions.CheckpointsDirectory, _temp.NewPath().ToString());
        config.Set(CheckpointingOptions.FsSmallFileThreshold, MemorySize.Parse("2mb"));

        using var log = new LoggerAuditing(typeof(FileSystemCheckpointStorage), LogLevel.Warning);
        var storage = Assert.IsType<FileSystemCheckpointStorage>(Load(clusterConfig: config));
        Assert.Equal(20 * 1024, storage.MinFileSizeThreshold);
        Assert.Contains("Ignoring invalid file size threshold value", Assert.Single(log.Messages));
    }

    /// <summary>Not in Java: a directory is required.</summary>
    [Fact]
    public void TestFileSystemCheckpointStorageWithoutDirectory()
    {
        var config = new Configuration();
        config.Set(CheckpointingOptions.CheckpointStorage, "filesystem");
        var exception = Assert.Throws<IllegalConfigurationException>(() => Load(clusterConfig: config));
        Assert.Contains("'execution.checkpointing.dir'", exception.Message);
    }

    // ------------------------------------------------------------------------
    //  High-availability default
    // ------------------------------------------------------------------------

    /// <summary>This tests the default behaviour in the case of configured high-availability. Specially, if
    /// not configured checkpoint directory, the memory state backend would not create arbitrary directory
    /// under HA persistence directory.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestHighAvailabilityDefault(bool withCheckpointPath)
    {
        // PORT NOTE: the options themselves come with high availability
        var config = new Configuration();
        config.SetString("high-availability.type", "zookeeper");
        config.SetString("high-availability.cluster-id", "myCluster");
        config.SetString("high-availability.storageDir", _temp.NewPath().ToString());
        var configWithStorage = new Configuration(config);
        configWithStorage.Set(CheckpointingOptions.CheckpointStorage, "jobmanager");

        Path? checkpointPath = withCheckpointPath ? _temp.NewPath() : null;
        if (checkpointPath is not null)
        {
            config.Set(CheckpointingOptions.CheckpointsDirectory, checkpointPath.ToString());
            configWithStorage.Set(CheckpointingOptions.CheckpointsDirectory, checkpointPath.ToString());
        }

        ICheckpointStorage[] loaded =
        [
            Load(new JobManagerCheckpointStorage(), clusterConfig: config),
            Load(clusterConfig: configWithStorage),
        ];
        Assert.All(loaded, storage =>
        {
            var memoryStorage = Assert.IsType<JobManagerCheckpointStorage>(storage);
            Assert.Null(memoryStorage.SavepointPath);
            Assert.Equal(checkpointPath, memoryStorage.CheckpointPath);
        });
    }

    // ------------------------------------------------------------------------

    /// <summary>A state backend that also implements checkpoint storage.</summary>
    private sealed class LegacyStateBackend : ModernStateBackend, ICheckpointStorage
    {
        public ICompletedCheckpointStorageLocation ResolveCheckpoint(string externalPointer) =>
            throw new NotSupportedException();

        public ICheckpointStorageAccess CreateCheckpointStorage(JobID jobId) =>
            throw new NotSupportedException();
    }

    private class ModernStateBackend : IStateBackend
    {
        public ICheckpointableKeyedStateBackend<TKey> CreateKeyedStateBackend<TKey>(
            KeyedStateBackendParameters<TKey> parameters) => throw new NotSupportedException();

        public IOperatorStateBackend CreateOperatorStateBackend(OperatorStateBackendParameters parameters) =>
            throw new NotSupportedException();
    }

    private sealed class MockStorage : ICheckpointStorage
    {
        public ICompletedCheckpointStorageLocation ResolveCheckpoint(string externalPointer) =>
            throw new NotSupportedException();

        public ICheckpointStorageAccess CreateCheckpointStorage(JobID jobId) =>
            throw new NotSupportedException();
    }

    private sealed class WorkingFactory : ICheckpointStorageFactory<MockStorage>
    {
        public MockStorage CreateFromConfig(IReadableConfig config) => new();
    }

    private sealed class FailingFactory : ICheckpointStorageFactory<ICheckpointStorage>
    {
        public ICheckpointStorage CreateFromConfig(IReadableConfig config) =>
            throw new IllegalConfigurationException("fail!");
    }
}
