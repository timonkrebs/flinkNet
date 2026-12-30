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

using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Filesystem;

/// <summary>A <see cref="IStreamStateHandle"/> for state that was written to a file stream. The differences
/// between <see cref="FileStateHandle"/> and <see cref="RelativeFileStateHandle"/> is that
/// <see cref="RelativeFileStateHandle"/> contains the relative path for the given handle.</summary>
public class RelativeFileStateHandle(Path path, string relativePath, long stateSize)
    : FileStateHandle(path, stateSize)
{
    /// <summary>The path of the file in the directory of the checkpoint.</summary>
    public string RelativePath { get; } = relativePath;

    public override bool Equals(object? obj) =>
        obj is RelativeFileStateHandle other && base.Equals(obj) && RelativePath == other.RelativePath;

    public override int GetHashCode() => HashCode.Combine(base.GetHashCode(), RelativePath);

    public override string ToString() =>
        $"RelativeFileStateHandle State: {FilePath}, {RelativePath} [{StateSize} bytes]";
}
