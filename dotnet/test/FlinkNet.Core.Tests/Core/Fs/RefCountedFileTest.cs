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
using Xunit;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>Tests for the <see cref="RefCountedFile"/>.</summary>
public sealed class RefCountedFileTest : IDisposable
{
    private readonly string _file = System.IO.Path.GetTempFileName();

    public void Dispose() => File.Delete(_file);

    [Fact]
    public void ReleaseToZeroRefCounterShouldDeleteTheFile()
    {
        var fileUnderTest = new RefCountedFile(_file);
        Assert.True(File.Exists(_file));

        Assert.True(fileUnderTest.Release());

        Assert.False(File.Exists(_file));
    }

    [Fact]
    public void RetainsShouldRequirePlusOneReleasesToDeleteTheFile()
    {
        // the reference counter always starts with 1 (not 0). This is why we need +1 releases
        var fileUnderTest = new RefCountedFile(_file);
        fileUnderTest.Retain();
        fileUnderTest.Retain();
        Assert.Equal(3, fileUnderTest.ReferenceCounter);

        for (int remaining = 2; remaining > 0; remaining--)
        {
            Assert.False(fileUnderTest.Release());
            Assert.Equal(remaining, fileUnderTest.ReferenceCounter);
            Assert.True(File.Exists(_file));
        }

        // the file is deleted now
        Assert.True(fileUnderTest.Release());
        Assert.False(File.Exists(_file));
    }
}
