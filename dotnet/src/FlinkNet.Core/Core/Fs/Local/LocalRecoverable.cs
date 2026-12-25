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

namespace FlinkNet.Core.Fs.Local;

/// <summary>An implementation of the resume and commit descriptor objects for local recoverable
/// streams.</summary>
[Internal]
public sealed class LocalRecoverable : IRecoverableWriter.IResumeRecoverable
{
    /// <summary>
    /// Creates a resumable for the given file at the given position.
    /// </summary>
    /// <param name="targetFile">The file to resume.</param>
    /// <param name="tempFile">The staging file.</param>
    /// <param name="offset">The position to resume from.</param>
    internal LocalRecoverable(string targetFile, string tempFile, long offset)
    {
        if (offset < 0)
        {
            throw new ArgumentException("offset must be >= 0");
        }
        ArgumentNullException.ThrowIfNull(targetFile);
        ArgumentNullException.ThrowIfNull(tempFile);

        TargetFile = targetFile;
        TempFile = tempFile;
        Offset = offset;
    }

    /// <summary>The file path for the final result file.</summary>
    public string TargetFile { get; }

    /// <summary>The file path of the staging file.</summary>
    public string TempFile { get; }

    /// <summary>The position to resume from.</summary>
    public long Offset { get; }

    public override string ToString() => $"LocalRecoverable {TempFile} @ {Offset} -> {TargetFile}";
}
