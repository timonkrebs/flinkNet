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
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Filesystem;

/// <summary><see cref="IStreamStateHandle"/> for state that was written to a file stream. The written data is
/// identified by the file path. The state can be read again by calling
/// <see cref="OpenInputStream"/>.</summary>
public class FileStateHandle : IStreamStateHandle
{
    /// <summary>Creates a new file state for the given file path.</summary>
    /// <param name="filePath">The path to the file that stores the state.</param>
    /// <param name="stateSize">The size of the state in the file, or -1 if it is not known.</param>
    public FileStateHandle(Path filePath, long stateSize)
    {
        ArgumentNullException.ThrowIfNull(filePath);
        ArgumentOutOfRangeException.ThrowIfLessThan(stateSize, -1);
        FilePath = filePath;
        StateSize = stateSize;
    }

    /// <summary>The path where this handle's state is stored, fully describing the file system.</summary>
    public Path FilePath { get; }

    /// <summary>The file size in bytes.</summary>
    public long StateSize { get; }

    /// <inheritdoc/>
    public Path MaybeGetPath() => FilePath;

    /// <inheritdoc/>
    public FSDataInputStream OpenInputStream() => FilePath.GetFileSystem().Open(FilePath);

    /// <inheritdoc/>
    public byte[]? AsBytesIfInMemory() => null;

    /// <inheritdoc/>
    public PhysicalStateHandleID StreamStateHandleID => new(FilePath.ToString());

    /// <summary>Discard the state by deleting the file that stores the state.</summary>
    /// <exception cref="IOException">Thrown, if the file deletion fails.</exception>
    public void DiscardState()
    {
        FileSystem fs = FilePath.GetFileSystem();

        Exception? actualException = null;
        bool success = true;
        try
        {
            success = fs.Delete(FilePath, recursive: false);
        }
        catch (Exception e)
        {
            actualException = e;
        }

        if ((!success || actualException is not null) && fs.Exists(FilePath))
        {
            throw new IOException(
                actualException is null
                    ? $"Unknown error caused the file '{FilePath}' to not be deleted."
                    : $"Could not delete the file '{FilePath}'.",
                actualException);
        }
    }

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: Java takes a path without an authority for a local one, such as
    /// hdfs:///checkpoints.</remarks>
    public void CollectSizeStats(StateObjectSizeStatsCollector collector) =>
        collector.Add(
            FilePath.ToUri().Scheme is null or "file"
                ? StateObjectLocation.LocalDisk
                : StateObjectLocation.Remote,
            StateSize);

    public override bool Equals(object? obj) => obj is FileStateHandle that && FilePath.Equals(that.FilePath);

    public override int GetHashCode() => FilePath.GetHashCode();

    public override string ToString() => $"File State: {FilePath} [{StateSize} bytes]";
}
