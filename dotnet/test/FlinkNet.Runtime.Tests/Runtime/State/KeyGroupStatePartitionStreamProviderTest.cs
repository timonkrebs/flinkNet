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

using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for the <see cref="KeyGroupStatePartitionStreamProvider"/>. Not in Java.</summary>
public class KeyGroupStatePartitionStreamProviderTest
{
    [Fact]
    public void TestStream()
    {
        var provider = new KeyGroupStatePartitionStreamProvider(new MemoryStream([7]), 5);

        Assert.Equal(5, provider.KeyGroupId);
        Assert.Equal(7, provider.GetStream().ReadByte());
    }

    /// <summary>A stream that couldn't be opened only matters to those who want to read it.</summary>
    [Fact]
    public void TestFailureWhileOpeningTheStream()
    {
        var failure = new IOException("The file is missing.");
        var provider = new KeyGroupStatePartitionStreamProvider(failure, 5);

        Assert.Equal(5, provider.KeyGroupId);
        var exception = Assert.Throws<IOException>(provider.GetStream);
        Assert.Equal("The file is missing.", exception.Message);
        Assert.Same(failure, exception.InnerException);
    }
}
