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

using FlinkNet.Annotations;
using FlinkNet.Core.Fs;

namespace FlinkNet.Runtime.State.Filesystem;

/// <summary>The wrapper manages metadata output stream close and commit.</summary>
[Internal]
public abstract class MetadataOutputStreamWrapper
{
    private volatile bool _closed;

    /// <summary>The stream to write and other operations.</summary>
    internal abstract FSDataOutputStream Output { get; }

    /// <summary>The function of once closing output stream and committing operation. It should be invoked by
    /// <see cref="CloseForCommit"/> indirectly instead of this function.</summary>
    private protected abstract void CloseForCommitAction();

    /// <summary>The function of once closing output stream operation. It should be invoked by
    /// <see cref="Close"/> indirectly instead of this function.</summary>
    private protected abstract void CloseAction();

    /// <summary>The function of aborting temporary files or doing nothing, which depends on the different
    /// output stream implementations.</summary>
    internal abstract void Cleanup();

    /// <summary>Checks whether the output stream has been closed before. If not, invokes
    /// <see cref="CloseForCommitAction"/> and marks it closed.</summary>
    internal void CloseForCommit()
    {
        if (_closed)
        {
            throw new IOException("The output stream has been closed. This should not happen.");
        }
        CloseForCommitAction();
        _closed = true;
    }

    /// <summary>Checks whether the output stream has been closed before. If not, invokes
    /// <see cref="CloseAction"/> and marks it closed.</summary>
    internal void Close()
    {
        if (_closed)
        {
            return;
        }
        CloseAction();
        _closed = true;
    }
}

/// <summary>Implementation of <see cref="MetadataOutputStreamWrapper"/> encapsulates the
/// <see cref="RecoverableFsDataOutputStream"/> for <see cref="FsCheckpointMetadataOutputStream"/>.</summary>
[Internal]
public class RecoverableStreamWrapper(RecoverableFsDataOutputStream output) : MetadataOutputStreamWrapper
{
    internal override FSDataOutputStream Output => output;

    private protected override void CloseForCommitAction() => output.CloseForCommit().Commit();

    private protected override void CloseAction() => output.Dispose();

    internal override void Cleanup()
    {
    }
}

/// <summary>Implementation of <see cref="MetadataOutputStreamWrapper"/> encapsulates the
/// <see cref="FSDataOutputStream"/> for <see cref="FsCheckpointMetadataOutputStream"/>.</summary>
[Internal]
public class FSDataOutputStreamWrapper(FileSystem fileSystem, Core.Fs.Path metadataFilePath)
    : MetadataOutputStreamWrapper
{
    private readonly FSDataOutputStream _output =
        fileSystem.Create(metadataFilePath, FileSystem.WriteMode.NoOverwrite);

    internal override FSDataOutputStream Output => _output;

    private protected override void CloseForCommitAction() => _output.Dispose();

    private protected override void CloseAction() => _output.Dispose();

    internal override void Cleanup() => fileSystem.Delete(metadataFilePath, recursive: false);
}
