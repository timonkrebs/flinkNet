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

/// <summary>A reference counted file which is deleted as soon as no caller holds a reference to the wrapped
/// file.</summary>
[Internal]
public class RefCountedFile : IRefCounted
{
    private int _references = 1;

    public RefCountedFile(string file)
    {
        ArgumentNullException.ThrowIfNull(file);
        File = file;
    }

    /// <summary>The path of the file.</summary>
    public string File { get; }

    public int ReferenceCounter => Volatile.Read(ref _references);

    public void Retain() => Interlocked.Increment(ref _references);

    /// <returns><c>true</c> if the reference counter reached 0 and the file is deleted</returns>
    public bool Release() => Interlocked.Decrement(ref _references) == 0 && TryDelete();

    private bool TryDelete()
    {
        try
        {
            System.IO.File.Delete(File);
            return true;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }
}
