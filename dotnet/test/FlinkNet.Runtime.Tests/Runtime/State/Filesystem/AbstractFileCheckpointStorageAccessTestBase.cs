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

/// <summary>Test base for file-system-based checkoint storage, such as the
/// <see cref="MemoryBackendCheckpointStorageAccess"/> and the
/// <see cref="FsCheckpointStorageAccess"/>.</summary>
public abstract class AbstractFileCheckpointStorageAccessTestBase : IDisposable
{
    protected TemporaryFolder Temp { get; } = new();

    public void Dispose()
    {
        Temp.Dispose();
        GC.SuppressFinalize(this);
    }

    // ------------------------------------------------------------------------
    //  factories for the actual state storage to be tested
    // ------------------------------------------------------------------------

    protected abstract ICheckpointStorageAccess CreateCheckpointStorage(
        Path checkpointDir, Path? savepointDir, bool createCheckpointSubDir);

    private ICheckpointStorageAccess NewStorage(Path? checkpointDir = null) =>
        CreateCheckpointStorage(checkpointDir ?? Temp.NewPath(), null, createCheckpointSubDir: true);

    // ------------------------------------------------------------------------
    //  pointers
    // ------------------------------------------------------------------------

    [Fact]
    public void TestPointerPathResolution()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        var metadataFile = new Path(Temp.NewPath(), AbstractFsCheckpointStorageAccess.MetadataFileName);
        string basePointer = metadataFile.GetParent()!.ToString();

        // create the storage for some random checkpoint directory
        ICheckpointStorageAccess storage = NewStorage();

        var data = new byte[23686];
        new Random(1).NextBytes(data);
        using (FSDataOutputStream output = fs.Create(metadataFile, FileSystem.WriteMode.NoOverwrite))
        {
            output.Write(data);
        }

        foreach (string pointer in new[] { metadataFile.ToString(), basePointer, basePointer + '/' })
        {
            ICompletedCheckpointStorageLocation completed = storage.ResolveCheckpoint(pointer);
            Assert.Equal(basePointer, completed.ExternalPointer);
            ValidateContents(completed.MetadataHandle, data);
        }
    }

    [Fact]
    public void TestFailingPointerPathResolution()
    {
        // create the storage for some random checkpoint directory
        ICheckpointStorageAccess storage = NewStorage();

        // null value
        Assert.Throws<ArgumentNullException>(() => storage.ResolveCheckpoint(null!));

        // empty string
        Assert.Throws<ArgumentException>(() => storage.ResolveCheckpoint(""));

        // not a file path at all
        Assert.ThrowsAny<IOException>(() => storage.ResolveCheckpoint("this-is_not/a#filepath.at.all"));

        // non-existing file
        Assert.ThrowsAny<IOException>(() => storage.ResolveCheckpoint(Temp.NewPath() + "_not_existing"));

        // a directory without a checkpoint
        var exception = Assert.Throws<FileNotFoundException>(
            () => storage.ResolveCheckpoint(Temp.NewPath().ToString()));
        Assert.Contains("Cannot find meta data file '_metadata'", exception.Message);
    }

    // ------------------------------------------------------------------------
    //  checkpoints
    // ------------------------------------------------------------------------

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestCreateCheckpointSubDirs(bool createCheckpointSubDir)
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path checkpointDir = Temp.NewPath();
        ICheckpointStorageAccess storage = CreateCheckpointStorage(
            checkpointDir, null, createCheckpointSubDir);
        storage.InitializeBaseLocationsForCheckpoint();
        storage.InitializeLocationForCheckpoint(42);

        IFileStatus[] children = fs.ListStatus(checkpointDir)!;
        Assert.NotEmpty(children);
        Assert.All(
            children, child => Assert.Equal(createCheckpointSubDir, fs.ListStatus(child.Path)!.Length > 0));
    }

    /// <summary>Validates that multiple checkpoints from different jobs with the same checkpoint ID do not
    /// interfere with each other.</summary>
    [Fact]
    public void TestPersistMultipleMetadataOnlyCheckpoints()
    {
        FileSystem fs = FileSystem.GetLocalFileSystem();
        Path checkpointDir = Temp.NewPath();
        const long CheckpointId = 177;

        ICheckpointStorageAccess storage1 = NewStorage(checkpointDir);
        storage1.InitializeBaseLocationsForCheckpoint();
        ICheckpointStorageAccess storage2 = NewStorage(checkpointDir);
        storage2.InitializeBaseLocationsForCheckpoint();

        ICheckpointStorageLocation location1 = storage1.InitializeLocationForCheckpoint(CheckpointId);
        ICheckpointStorageLocation location2 = storage2.InitializeLocationForCheckpoint(CheckpointId);

        byte[] data1 = [77, 66, 55, 99, 88];
        byte[] data2 = [1, 3, 2, 5, 4];
        string result1 = WriteMetadata(location1, data1).ExternalPointer;
        string result2 = WriteMetadata(location2, data2).ExternalPointer;

        // check that this went to a file, but in a nested directory structure

        // one directory per storage
        IFileStatus[] files = fs.ListStatus(checkpointDir)!;
        Assert.Equal(2, files.Length);

        // in each per-storage directory, one for the checkpoint
        Assert.All(files, file => Assert.NotEmpty(fs.ListStatus(file.Path)!));
        Assert.True(fs.Exists(new Path(result1, AbstractFsCheckpointStorageAccess.MetadataFileName)));
        Assert.True(fs.Exists(new Path(result2, AbstractFsCheckpointStorageAccess.MetadataFileName)));

        // check that both storages can resolve each others contents
        foreach (ICheckpointStorageAccess storage in new[] { storage1, storage2 })
        {
            ValidateContents(storage.ResolveCheckpoint(result1).MetadataHandle, data1);
            ValidateContents(storage.ResolveCheckpoint(result2).MetadataHandle, data2);
        }
    }

    [Fact]
    public void WriteToAlreadyExistingCheckpointFails()
    {
        ICheckpointStorageAccess storage = NewStorage();
        storage.InitializeBaseLocationsForCheckpoint();
        ICheckpointStorageLocation location = storage.InitializeLocationForCheckpoint(177);

        // write to the metadata file for the checkpoint
        WriteMetadata(location, [8, 8, 4, 5, 2, 6, 3]);

        // create another writer to the metadata file for the checkpoint
        Assert.Throws<IOException>(() => location.CreateMetadataOutputStream());
    }

    // ------------------------------------------------------------------------
    //  savepoints
    // ------------------------------------------------------------------------

    [Fact]
    public void TestSavepointPathConfiguredAndTarget()
    {
        Path savepointDir = Temp.NewPath();
        Path customDir = Temp.NewPath();
        CheckSavepoint(savepointDir, customDir, customDir);
    }

    [Fact]
    public void TestSavepointPathConfiguredNoTarget()
    {
        Path savepointDir = Temp.NewPath();
        CheckSavepoint(savepointDir, null, savepointDir);
    }

    [Fact]
    public void TestNoSavepointPathConfiguredAndTarget()
    {
        Path customDir = Temp.NewPath();
        CheckSavepoint(null, customDir, customDir);
    }

    [Fact]
    public void TestNoSavepointPathConfiguredNoTarget()
    {
        ICheckpointStorageAccess storage = NewStorage();
        Assert.Throws<ArgumentException>(() => storage.InitializeLocationForSavepoint(1337, null));
    }

    private void CheckSavepoint(Path? savepointDir, Path? customDir, Path expectedParent)
    {
        ICheckpointStorageAccess storage =
            CreateCheckpointStorage(Temp.NewPath(), savepointDir, createCheckpointSubDir: true);
        ICheckpointStorageLocation location =
            storage.InitializeLocationForSavepoint(52452, customDir?.ToString());

        byte[] data = [77, 66, 55, 99, 88];
        ICompletedCheckpointStorageLocation completed = WriteMetadata(location, data);
        Assert.Equal(expectedParent, new Path(completed.ExternalPointer).GetParent());
        Assert.StartsWith("savepoint-", new Path(completed.ExternalPointer).GetName());
        ValidateContents(completed.MetadataHandle, data);

        // validate that the correct directory was used
        var fileStateHandle = Assert.IsType<FileStateHandle>(completed.MetadataHandle);
        Assert.Equal(expectedParent, fileStateHandle.FilePath.GetParent()!.GetParent());
    }

    /// <summary>Not in Java: the directory of a failed checkpoint is deleted with everything in it, and that
    /// of a completed one only if it is empty.</summary>
    [Fact]
    public void TestDisposeLocations()
    {
        ICheckpointStorageAccess storage = NewStorage();
        ICheckpointStorageLocation failed =
            storage.InitializeLocationForSavepoint(1, Temp.NewPath().ToString());
        ICompletedCheckpointStorageLocation completed = WriteMetadata(failed, [1]);
        string directory = new Path(completed.ExternalPointer).GetPath();

        Assert.Throws<IOException>(completed.DisposeStorageLocation);
        Assert.True(Directory.Exists(directory));

        failed.DisposeOnFailure();
        Assert.False(Directory.Exists(directory));

        completed = WriteMetadata(storage.InitializeLocationForSavepoint(2, Temp.NewPath().ToString()), [1]);
        completed.MetadataHandle.DiscardState();
        completed.DisposeStorageLocation();
        Assert.False(Directory.Exists(new Path(completed.ExternalPointer).GetPath()));
    }

    // ------------------------------------------------------------------------
    //  utilities
    // ------------------------------------------------------------------------

    private static ICompletedCheckpointStorageLocation WriteMetadata(
        ICheckpointStorageLocation location, byte[] data)
    {
        using CheckpointMetadataOutputStream output = location.CreateMetadataOutputStream();
        output.Write(data);
        return output.CloseAndFinalizeCheckpoint();
    }

    protected static void ValidateContents(IStreamStateHandle handle, byte[] expected)
    {
        Assert.Equal(expected.Length, handle.StateSize);
        using FSDataInputStream input = handle.OpenInputStream();
        var buffer = new byte[expected.Length];
        input.ReadExactly(buffer);
        Assert.Equal(expected, buffer);
        Assert.Equal(-1, input.ReadByte());
    }

    /// <summary>The local file system, which all tests of this class use.</summary>
    protected static FileSystem LocalFs => LocalFileSystem.SharedInstance;
}
