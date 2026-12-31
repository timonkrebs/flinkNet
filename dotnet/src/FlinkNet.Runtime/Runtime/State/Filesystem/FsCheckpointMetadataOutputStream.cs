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
using Microsoft.Extensions.Logging;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Filesystem;

/// <summary>A <see cref="CheckpointMetadataOutputStream"/> that writes a specified file and directory, and
/// returns a <see cref="FsCompletedCheckpointStorageLocation"/> upon closing.</summary>
public sealed class FsCheckpointMetadataOutputStream : CheckpointMetadataOutputStream
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(FsCheckpointMetadataOutputStream));

    private readonly object _lock = new();

    private readonly FileSystem _fileSystem;

    private readonly Path _metadataFilePath;

    private readonly Path _exclusiveCheckpointDir;

    private readonly MetadataOutputStreamWrapper _outputStreamWrapper;

    private volatile bool _closed;

    /// <param name="fileSystem">The file system of the checkpoint.</param>
    /// <param name="metadataFilePath">The file, which must not exist yet.</param>
    /// <param name="exclusiveCheckpointDir">The directory of the checkpoint.</param>
    public FsCheckpointMetadataOutputStream(
        FileSystem fileSystem, Path metadataFilePath, Path exclusiveCheckpointDir)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(metadataFilePath);
        ArgumentNullException.ThrowIfNull(exclusiveCheckpointDir);
        _fileSystem = fileSystem;
        _metadataFilePath = metadataFilePath;
        _exclusiveCheckpointDir = exclusiveCheckpointDir;
        _outputStreamWrapper = GetOutputStreamWrapper(fileSystem, metadataFilePath);
    }

    public bool IsClosed => _closed;

    /// <inheritdoc/>
    public override void WriteByte(byte value) => _outputStreamWrapper.Output.WriteByte(value);

    /// <inheritdoc/>
    public override void Write(ReadOnlySpan<byte> buffer) => _outputStreamWrapper.Output.Write(buffer);

    /// <inheritdoc/>
    public override long GetPos() => _outputStreamWrapper.Output.GetPos();

    /// <inheritdoc/>
    public override void Flush() => _outputStreamWrapper.Output.Flush();

    /// <inheritdoc/>
    public override void Sync() => _outputStreamWrapper.Output.Sync();

    /// <inheritdoc/>
    public override FsCompletedCheckpointStorageLocation CloseAndFinalizeCheckpoint()
    {
        using (FlinkNet.Util.Concurrent.Synchronized.On(_lock))
        {
            if (_closed)
            {
                throw new IOException("Stream has already been closed and discarded.");
            }

            try
            {
                long size = GetSizeOrZero();
                _outputStreamWrapper.CloseForCommit();
                return new FsCompletedCheckpointStorageLocation(
                    _fileSystem,
                    _exclusiveCheckpointDir,
                    new FileStateHandle(_metadataFilePath, size),
                    _metadataFilePath.GetParent()!.ToString());
            }
            catch (Exception e)
            {
                try
                {
                    _outputStreamWrapper.Cleanup();
                }
                catch (Exception deleteException)
                {
                    Log.LogWarning(
                        deleteException,
                        "Could not delete the checkpoint stream file {File}.",
                        _metadataFilePath);
                }
                throw new IOException(
                    $"Could not flush and close the file system output stream to {_metadataFilePath} in "
                        + "order to obtain the stream state handle",
                    e);
            }
            finally
            {
                _closed = true;
            }
        }
    }

    /// <inheritdoc/>
    protected override void Dispose(bool disposing)
    {
        if (disposing && !_closed)
        {
            _closed = true;
            try
            {
                _outputStreamWrapper.Close();
                _outputStreamWrapper.Cleanup();
            }
            catch (Exception e)
            {
                Log.LogWarning(e, "Could not close the state stream for {File}.", _metadataFilePath);
            }
        }
        base.Dispose(disposing);
    }

    /// <summary>Makes a best effort attempt to figure out the size.</summary>
    private long GetSizeOrZero()
    {
        try
        {
            return GetPos();
        }
        catch (Exception)
        {
            return 0;
        }
    }

    internal static MetadataOutputStreamWrapper GetOutputStreamWrapper(
        FileSystem fileSystem, Path metadataFilePath)
    {
        if (fileSystem.Exists(metadataFilePath))
        {
            throw new IOException($"Target file {metadataFilePath} already exists.");
        }

        try
        {
            return new RecoverableStreamWrapper(fileSystem.CreateRecoverableWriter().Open(metadataFilePath));
        }
        catch (Exception e)
        {
            Log.LogInformation(
                "Cannot create recoverable writer due to {Reason}, will use the ordinary writer.", e.Message);
        }
        return new FSDataOutputStreamWrapper(fileSystem, metadataFilePath);
    }
}
