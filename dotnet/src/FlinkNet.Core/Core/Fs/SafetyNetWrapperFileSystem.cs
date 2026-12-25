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
using FlinkNet.Util;

namespace FlinkNet.Core.Fs;

/// <summary>
/// This is a <see cref="IWrappingProxy{T}"/> around <see cref="FileSystem"/> which (i) wraps all opened
/// streams as <see cref="ClosingFSDataInputStream"/> or <see cref="ClosingFSDataOutputStream"/> and (ii)
/// registers them to a <see cref="SafetyNetCloseableRegistry"/>.
///
/// <para>Streams obtained by this are therefore managed by the <see cref="SafetyNetCloseableRegistry"/> to
/// prevent resource leaks from unclosed streams. This does not apply to those of an
/// <see cref="IRecoverableWriter"/>.</para>
/// </summary>
[Internal]
public class SafetyNetWrapperFileSystem : FileSystem, IWrappingProxy<FileSystem>
{
    private readonly SafetyNetCloseableRegistry _registry;
    private readonly FileSystem _unsafeFileSystem;

    public SafetyNetWrapperFileSystem(FileSystem unsafeFileSystem, SafetyNetCloseableRegistry registry)
    {
        ArgumentNullException.ThrowIfNull(unsafeFileSystem);
        ArgumentNullException.ThrowIfNull(registry);
        _unsafeFileSystem = unsafeFileSystem;
        _registry = registry;
    }

    public FileSystem WrappedDelegate => _unsafeFileSystem;

    public override Path GetWorkingDirectory() => _unsafeFileSystem.GetWorkingDirectory();

    public override Path GetHomeDirectory() => _unsafeFileSystem.GetHomeDirectory();

    public override PathUri GetUri() => _unsafeFileSystem.GetUri();

    public override IFileStatus GetFileStatus(Path f) => _unsafeFileSystem.GetFileStatus(f);

    public override IRecoverableWriter CreateRecoverableWriter() =>
        _unsafeFileSystem.CreateRecoverableWriter();

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: Java does not override this method, so the writer does not get the
    /// configuration.</remarks>
    public override IRecoverableWriter CreateRecoverableWriter(
        IReadOnlyDictionary<string, string>? configuration) =>
        _unsafeFileSystem.CreateRecoverableWriter(configuration);

    public override IBlockLocation[] GetFileBlockLocations(IFileStatus file, long start, long len) =>
        _unsafeFileSystem.GetFileBlockLocations(file, start, len);

    public override FSDataInputStream Open(Path f) =>
        ClosingFSDataInputStream.WrapSafe(_unsafeFileSystem.Open(f), _registry, f.ToString());

    public override IFileStatus[]? ListStatus(Path f) => _unsafeFileSystem.ListStatus(f);

    public override bool Exists(Path f) => _unsafeFileSystem.Exists(f);

    public override bool Delete(Path f, bool recursive) => _unsafeFileSystem.Delete(f, recursive);

    public override bool Mkdirs(Path f) => _unsafeFileSystem.Mkdirs(f);

    public override FSDataOutputStream Create(Path f, WriteMode overwriteMode) =>
        ClosingFSDataOutputStream.WrapSafe(
            _unsafeFileSystem.Create(f, overwriteMode), _registry, f.ToString());

    public override bool Rename(Path src, Path dst) => _unsafeFileSystem.Rename(src, dst);

    public override bool IsDistributedFS => _unsafeFileSystem.IsDistributedFS;
}
