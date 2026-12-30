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

using System.Text;
using FlinkNet.Api.Common;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Fs.Local;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Filesystem;
using FlinkNet.Tests.TestUtils;
using Xunit;
using FsCheckpointStateOutputStream =
    FlinkNet.Runtime.State.Filesystem.FsCheckpointStreamFactory.FsCheckpointStateOutputStream;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Tests.Runtime.State.Filesystem;

/// <summary>Tests for the <see cref="FsCheckpointStorageAccess"/>, which implements the checkpoint
/// storage.</summary>
public class FsCheckpointStorageAccessTest : AbstractFileCheckpointStorageAccessTestBase
{
    private const int FileSizeThreshold = 1024;
    private const int WriteBufferSize = 4096;

    // ------------------------------------------------------------------------
    //  General Fs-based checkpoint storage tests, inherited
    // ------------------------------------------------------------------------

    protected override ICheckpointStorageAccess CreateCheckpointStorage(
        Path checkpointDir, Path? savepointDir, bool createCheckpointSubDir) =>
        new FsCheckpointStorageAccess(
            checkpointDir,
            savepointDir,
            createCheckpointSubDir,
            new JobID(),
            FileSizeThreshold,
            WriteBufferSize);

    private FsCheckpointStorageAccess NewStorage(
        Path? checkpointDir = null, Path? savepointDir = null, int fileSizeThreshold = FileSizeThreshold) =>
        new(
            checkpointDir ?? Temp.NewPath(),
            savepointDir,
            createCheckpointSubDirs: true,
            new JobID(),
            fileSizeThreshold,
            WriteBufferSize);

    // ------------------------------------------------------------------------
    //  FsCheckpointStorage-specific tests
    // ------------------------------------------------------------------------

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestSavepointsInOneDirectory(bool defaultLocation)
    {
        Path savepointDir = Temp.NewPath();
        FsCheckpointStorageAccess storage = NewStorage(savepointDir: defaultLocation ? savepointDir : null);
        var location = Assert.IsType<FsCheckpointStorageLocation>(
            storage.InitializeLocationForSavepoint(52452, defaultLocation ? null : savepointDir.ToString()));

        // all state types should be in the expected location
        Assert.Equal(savepointDir, location.CheckpointDirectory.GetParent());
        Assert.Equal(savepointDir, location.SharedStateDirectory.GetParent());
        Assert.Equal(savepointDir, location.TaskOwnedStateDirectory.GetParent());

        // cleanup
        location.DisposeOnFailure();
        Assert.Empty(LocalFs.ListStatus(savepointDir)!);
    }

    [Fact]
    public void TestTaskOwnedStateStream()
    {
        byte[] state = Encoding.UTF8.GetBytes("Flopsy, Mopsy, Cotton Tail, Peter");

        // we chose a small size threshold here to force the state to disk
        using CheckpointStateOutputStream stream =
            NewStorage(fileSizeThreshold: 10).CreateTaskOwnedStateStream();
        Assert.IsType<FsCheckpointStateOutputStream>(stream);

        stream.Write(state);
        var handle = Assert.IsType<FileStateHandle>(stream.CloseAndGetHandle());

        // check that the state is in the correct directory
        Assert.Equal(
            AbstractFsCheckpointStorageAccess.CheckpointTaskOwnedStateDir,
            handle.FilePath.GetParent()!.GetName());
        ValidateContents(handle, state);
    }

    [Fact]
    public void TestDirectoriesForExclusiveAndSharedState()
    {
        var location = new FsCheckpointStorageLocation(
            LocalFs,
            Temp.NewPath(),
            Temp.NewPath(),
            Temp.NewPath(),
            CheckpointStorageLocationReference.Default,
            FileSizeThreshold,
            WriteBufferSize);

        Assert.NotEqual(location.SharedStateDirectory, location.CheckpointDirectory);
        Assert.Empty(LocalFs.ListStatus(location.CheckpointDirectory)!);
        Assert.Empty(LocalFs.ListStatus(location.SharedStateDirectory)!);

        IStreamStateHandle Write(CheckpointedStateScope scope)
        {
            using var stream =
                (FsCheckpointStateOutputStream)location.CreateCheckpointStateOutputStream(scope);
            stream.WriteByte(42);
            stream.FlushToFile();
            return stream.CloseAndGetHandle()!;
        }

        // create exclusive state
        IStreamStateHandle exclusiveHandle = Write(CheckpointedStateScope.Exclusive);
        Assert.Single(LocalFs.ListStatus(location.CheckpointDirectory)!);
        Assert.Empty(LocalFs.ListStatus(location.SharedStateDirectory)!);

        // create shared state
        IStreamStateHandle sharedHandle = Write(CheckpointedStateScope.Shared);
        Assert.Single(LocalFs.ListStatus(location.CheckpointDirectory)!);
        Assert.Single(LocalFs.ListStatus(location.SharedStateDirectory)!);

        // drop state
        exclusiveHandle.DiscardState();
        sharedHandle.DiscardState();
        Assert.Empty(LocalFs.ListStatus(location.CheckpointDirectory)!);
        Assert.Empty(LocalFs.ListStatus(location.SharedStateDirectory)!);
    }

    /// <summary>This test checks that the expected mkdirs action for checkpoint storage, only be called when
    /// InitializeBaseLocationsForCheckpoint and not called when ResolveCheckpointStorageLocation.</summary>
    [Fact]
    public void TestStorageLocationMkdirs()
    {
        FsCheckpointStorageAccess storage = NewStorage();
        string baseDir = storage.CheckpointsDirectory.GetPath();
        Assert.False(Directory.Exists(baseDir));

        // mkdirs would only be called when initializeBaseLocations
        storage.InitializeBaseLocationsForCheckpoint();
        Assert.True(Directory.Exists(baseDir));

        // mkdir would not be called when resolveCheckpointStorageLocation
        storage = NewStorage();
        var location = Assert.IsType<FsCheckpointStorageLocation>(
            storage.ResolveCheckpointStorageLocation(177, CheckpointStorageLocationReference.Default));
        Assert.False(Directory.Exists(location.CheckpointDirectory.GetPath()));
    }

    [Fact]
    public void TestResolveCheckpointStorageLocation()
    {
        var checkpointFileSystem = new TestFileSystem();
        FileSystem.RegisterFileSystem("storage-access-test", checkpointFileSystem);
        FsCheckpointStorageAccess storage = NewStorage(new Path("storage-access-test:///checkpoint/"));

        var checkpointLocation = Assert.IsType<FsCheckpointStorageLocation>(
            storage.ResolveCheckpointStorageLocation(1, CheckpointStorageLocationReference.Default));
        Assert.Same(checkpointFileSystem, checkpointLocation.FileSystem);
        Assert.Equal("chk-1", checkpointLocation.CheckpointDirectory.GetName());

        CheckpointStorageLocationReference savepointReference =
            AbstractFsCheckpointStorageAccess.EncodePathAsReference(new Path("file:///savepoint/"));
        var savepointLocation = Assert.IsType<FsCheckpointStorageLocation>(
            storage.ResolveCheckpointStorageLocation(2, savepointReference));
        Assert.Same(LocalFileSystem.SharedInstance, savepointLocation.FileSystem);
        Assert.Equal(new Path("file:///savepoint"), savepointLocation.CheckpointDirectory);
        Assert.Equal(savepointReference, savepointLocation.LocationReference);
    }

    /// <summary>Not in Java: the sizes are passed on to all streams.</summary>
    [Fact]
    public void TestSizes()
    {
        var files = new List<DiscardingStream>();
        var fileSystem = new TestFileSystem
        {
            OnCreate = _ =>
            {
                files.Add(new DiscardingStream());
                return files[^1];
            },
            OnMkdirs = _ => true,
        };
        FileSystem.RegisterFileSystem("storage-access-test-sizes", fileSystem);
        var directory = new Path("storage-access-test-sizes:///checkpoint/");

        void Check(int threshold, int bufferSize, int expectedBuffer)
        {
            var storage = new FsCheckpointStorageAccess(
                directory, directory, new JobID(), threshold, bufferSize);
            ICheckpointStreamFactory[] factories =
            [
                storage.InitializeLocationForCheckpoint(1),
                storage.InitializeLocationForSavepoint(1, null),
                storage.ResolveCheckpointStorageLocation(1, CheckpointStorageLocationReference.Default),
                storage.ResolveCheckpointStorageLocation(
                    1, AbstractFsCheckpointStorageAccess.EncodePathAsReference(directory)),
            ];
            CheckpointStateOutputStream[] streams =
            [
                .. factories.Select(factory =>
                    factory.CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive)),
                storage.CreateTaskOwnedStateStream(),
            ];
            foreach (CheckpointStateOutputStream stream in streams)
            {
                files.Clear();
                stream.Write(new byte[threshold - 1]);
                stream.WriteByte(1);
                stream.Flush();
                Assert.Empty(files);

                stream.WriteByte(1);
                stream.Flush();
                Assert.Equal(threshold + 1, Assert.Single(files).GetPos());

                stream.Write(new byte[expectedBuffer - 1]);
                stream.WriteByte(1);
                Assert.Equal(threshold + 1, files[0].GetPos());
                stream.WriteByte(1);
                Assert.Equal(threshold + 1 + expectedBuffer, files[0].GetPos());
                stream.Dispose();
            }
        }

        Check(threshold: 10, bufferSize: 20, expectedBuffer: 20);
        Check(threshold: 30, bufferSize: 20, expectedBuffer: 30);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInvalidArguments()
    {
        Path directory = Temp.NewPath();
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new FsCheckpointStorageAccess(directory, null, new JobID(), -1, 10));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new FsCheckpointStorageAccess(directory, null, new JobID(), 10, -1));
        Assert.Throws<ArgumentNullException>(
            () => new FsCheckpointStorageAccess(directory, null, null!, 0, 0));
        Assert.Throws<ArgumentNullException>(
            () => new FsCheckpointStorageAccess(LocalFs, null!, null, false, new JobID(), 0, 0));
        Assert.Throws<ArgumentNullException>(
            () => new FsCheckpointStorageAccess(null!, directory, null, false, new JobID(), 0, 0));

        var storage = new FsCheckpointStorageAccess(directory, null, new JobID(), 0, 0);
        Assert.Throws<ArgumentException>(() => storage.InitializeLocationForCheckpoint(-1));
        var location = (FsCheckpointStorageLocation)storage.InitializeLocationForCheckpoint(0);
        Assert.True(Directory.Exists(location.CheckpointDirectory.GetPath()));
    }

    /// <summary>Not in Java: directories that can't be created lead to a clear error.</summary>
    [Fact]
    public void TestMkdirsFails()
    {
        var created = new List<Path>();
        string failing = "shared";
        var fileSystem = new TestFileSystem
        {
            OnMkdirs = path =>
            {
                created.Add(path);
                return path.GetName() != failing;
            },
        };
        var directory = new Path("/checkpoints");
        var storage = new FsCheckpointStorageAccess(
            fileSystem, directory, null, createCheckpointSubDirs: false, new JobID(), 0, 0);

        var exception = Assert.Throws<IOException>(storage.InitializeBaseLocationsForCheckpoint);
        Assert.Equal(
            "Failed to create directory for shared state: /checkpoints/shared", exception.Message);
        Assert.Equal([new Path(directory, "shared")], created);

        failing = "taskowned";
        exception = Assert.Throws<IOException>(storage.InitializeBaseLocationsForCheckpoint);
        Assert.Equal(
            "Failed to create directory for task owned state: /checkpoints/taskowned", exception.Message);

        failing = "";
        storage.InitializeBaseLocationsForCheckpoint();
        Assert.Equal(new Path(directory, "taskowned"), created[^1]);
        Assert.Equal(5, created.Count);
    }

    /// <summary>Not in Java: another name is tried if the directory of a savepoint can't be
    /// created.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestMkdirsOfSavepointFails(bool throws)
    {
        var created = new HashSet<Path>();
        int failures = 9;
        var fileSystem = new TestFileSystem
        {
            OnMkdirs = path =>
            {
                Assert.True(created.Add(path));
                return created.Count > failures
                    || (throws ? throw new IOException("expected") : false);
            },
        };
        string scheme = "storage-access-test-mkdirs-" + throws;
        FileSystem.RegisterFileSystem(scheme, fileSystem);
        FsCheckpointStorageAccess storage = NewStorage(savepointDir: new Path(scheme + ":///savepoint"));
        storage.InitializeLocationForSavepoint(1, null);
        Assert.Equal(10, created.Count);

        created.Clear();
        failures = 10;
        var exception = Assert.Throws<IOException>(() => storage.InitializeLocationForSavepoint(1, null));
        Assert.StartsWith("Failed to create savepoint directory at " + scheme, exception.Message);
        Assert.Equal(throws ? "expected" : null, exception.InnerException?.Message);
        Assert.Equal(10, created.Count);
    }
}
