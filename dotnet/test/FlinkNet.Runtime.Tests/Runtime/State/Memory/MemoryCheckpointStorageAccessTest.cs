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
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Tests.Runtime.State.Filesystem;
using Xunit;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Runtime.State.Memory;

/// <summary>Tests for the <see cref="MemoryBackendCheckpointStorageAccess"/>.</summary>
public class MemoryCheckpointStorageAccessTest : AbstractFileCheckpointStorageAccessTestBase
{
    private const int DefaultMaxStateSize = JobManagerCheckpointStorage.DefaultMaxStateSize;

    // ------------------------------------------------------------------------
    //  General Fs-based checkpoint storage tests, inherited
    // ------------------------------------------------------------------------

    protected override ICheckpointStorageAccess CreateCheckpointStorage(
        Path checkpointDir, Path? savepointDir, bool createCheckpointSubDir) =>
        NewStorage(checkpointDir, savepointDir, createCheckpointSubDir);

    private static MemoryBackendCheckpointStorageAccess NewStorage(
        Path? checkpointDir = null, Path? savepointDir = null, bool createCheckpointSubDir = true) =>
        new(new JobID(), checkpointDir, savepointDir, createCheckpointSubDir, DefaultMaxStateSize);

    // ------------------------------------------------------------------------
    //  MemoryCheckpointStorage-specific tests
    // ------------------------------------------------------------------------

    [Fact]
    public void TestParametrizationDefault()
    {
        var storage = Assert.IsType<MemoryBackendCheckpointStorageAccess>(
            new JobManagerCheckpointStorage().CreateCheckpointStorage(new JobID()));

        Assert.False(storage.SupportsHighlyAvailableStorage);
        Assert.False(storage.HasDefaultSavepointLocation);
        Assert.Null(storage.DefaultSavepointDirectory);
        Assert.Equal(DefaultMaxStateSize, storage.MaxStateSize);
    }

    [Fact]
    public void TestParametrizationDirectories()
    {
        ICheckpointStorageAccess storage =
            new JobManagerCheckpointStorage(Temp.NewPath().ToString()).CreateCheckpointStorage(new JobID());
        Assert.True(storage.SupportsHighlyAvailableStorage);
    }

    [Fact]
    public void TestParametrizationStateSize()
    {
        var storage = Assert.IsType<MemoryBackendCheckpointStorageAccess>(
            new JobManagerCheckpointStorage(17).CreateCheckpointStorage(new JobID()));
        Assert.Equal(17, storage.MaxStateSize);
    }

    [Fact]
    public void TestNonPersistentCheckpointLocation()
    {
        MemoryBackendCheckpointStorageAccess storage = NewStorage();
        ICheckpointStorageLocation location = storage.InitializeLocationForCheckpoint(9);

        using CheckpointMetadataOutputStream stream = location.CreateMetadataOutputStream();
        stream.WriteByte(99);
        ICompletedCheckpointStorageLocation completed = stream.CloseAndFinalizeCheckpoint();
        Assert.Equal([99], Assert.IsType<ByteStreamStateHandle>(completed.MetadataHandle).Data);

        // the reference is not valid in that case
        Assert.Throws<FileNotFoundException>(() => storage.ResolveCheckpoint(completed.ExternalPointer));

        // Not in Java
        Assert.Throws<IOException>(() => stream.CloseAndFinalizeCheckpoint());
        CheckpointMetadataOutputStream closedStream = location.CreateMetadataOutputStream();
        closedStream.Write([1, 2, 3], 1, 2);
        Assert.Equal(2, closedStream.GetPos());
        closedStream.Dispose();
        Assert.Throws<IOException>(() => closedStream.CloseAndFinalizeCheckpoint());
    }

    [Fact]
    public void TestLocationReference()
    {
        // non persistent memory state backend for checkpoint
        Assert.True(NewStorage().InitializeLocationForCheckpoint(42).LocationReference.IsDefaultReference);

        // persistent memory state backend for checkpoint
        Assert.True(
            NewStorage(Temp.NewPath())
                .InitializeLocationForCheckpoint(42)
                .LocationReference
                .IsDefaultReference);

        // memory state backend for savepoint
        Assert.True(
            NewStorage().InitializeLocationForSavepoint(1337, Temp.NewPath().ToString())
                .LocationReference.IsDefaultReference);
    }

    [Fact]
    public void TestTaskOwnedStateStream()
    {
        byte[] state = [1, 2, 3, 4];
        using CheckpointStateOutputStream stream = NewStorage().CreateTaskOwnedStateStream();
        Assert.IsType<MemCheckpointStreamFactory.MemoryCheckpointOutputStream>(stream);
        stream.Write(state);
        Assert.Equal(state, Assert.IsType<ByteStreamStateHandle>(stream.CloseAndGetHandle()).Data);
    }

    /// <summary>This test checks that the expected mkdirs action for checkpoint storage, only called when
    /// InitializeLocationForCheckpoint.</summary>
    [Fact]
    public void TestStorageLocationMkdirs()
    {
        MemoryBackendCheckpointStorageAccess storage = NewStorage(new Path(Temp.NewPath(), "chk"));
        string baseDir = storage.CheckpointsDirectory!.GetPath();
        Assert.False(Directory.Exists(baseDir));

        storage.InitializeLocationForCheckpoint(177);
        Assert.True(Directory.Exists(baseDir));
    }

    /// <summary>Not in Java: the state itself never goes into a file.</summary>
    [Fact]
    public void TestStateStaysInMemory()
    {
        MemoryBackendCheckpointStorageAccess storage = NewStorage(Temp.NewPath());
        ICheckpointStreamFactory factory =
            storage.ResolveCheckpointStorageLocation(1, CheckpointStorageLocationReference.Default);
        foreach (CheckpointedStateScope scope in Enum.GetValues<CheckpointedStateScope>())
        {
            using CheckpointStateOutputStream stream = factory.CreateCheckpointStateOutputStream(scope);
            stream.Write(new byte[100_000]);
            Assert.IsType<ByteStreamStateHandle>(stream.CloseAndGetHandle());
        }
    }
    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInvalidArguments()
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new MemoryBackendCheckpointStorageAccess(new JobID(), null, null, true, 0));
        Assert.Throws<ArgumentNullException>(
            () => new MemoryBackendCheckpointStorageAccess(null!, null, null, true, 1));
        Assert.Throws<ArgumentOutOfRangeException>(() => NewStorage().InitializeLocationForCheckpoint(-1));
        NewStorage().InitializeLocationForCheckpoint(0);

        // there is no default for savepoints
        var exception = Assert.Throws<ArgumentException>(
            () => NewStorage().InitializeLocationForSavepoint(1, null));
        Assert.Equal(
            "No savepoint location given and no default location configured.", exception.Message);
    }

    /// <summary>Not in Java: the maximum size applies to all streams for state.</summary>
    [Fact]
    public void TestMaximumSize()
    {
        var storage = new MemoryBackendCheckpointStorageAccess(new JobID(), Temp.NewPath(), null, true, 3);
        CheckpointStateOutputStream[] streams =
        [
            storage.CreateTaskOwnedStateStream(),
            .. new ICheckpointStreamFactory[]
            {
                storage.InitializeLocationForCheckpoint(1),
                storage.InitializeLocationForSavepoint(1, Temp.NewPath().ToString()),
                storage.ResolveCheckpointStorageLocation(1, CheckpointStorageLocationReference.Default),
                new MemoryBackendCheckpointStorageAccess(new JobID(), null, null, true, 3)
                    .InitializeLocationForCheckpoint(1),
            }.Select(factory => factory.CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive)),
        ];
        foreach (CheckpointStateOutputStream stream in streams)
        {
            stream.Write([1, 2, 3, 4]);
            var exception = Assert.Throws<IOException>(() => stream.CloseAndGetHandle());
            Assert.Contains("Size=4, maxSize=3", exception.Message);
        }
    }
}
