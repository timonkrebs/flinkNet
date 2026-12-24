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

using FlinkNet.Api.Common;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Api.Common;

public class JobIDTest
{
    private const string HexString = "fd72014d4c864993a2e5a9287b4a9c5d";

    [Fact]
    public void TestConvertToByteArray()
    {
        var origID = new JobID();

        Assert.Equal(origID, JobID.FromByteArray(origID.GetBytes()));
        Assert.Equal(origID, new JobID(origID.LowerPart, origID.UpperPart));
        Assert.NotEqual(origID, JobID.Generate());
    }

    [Fact]
    public void TestConvertToHexString()
    {
        JobID id = JobID.FromHexString(HexString);

        Assert.Equal(HexString, id.ToHexString());
        Assert.Equal(HexString, id.ToString());
        Assert.Equal(id, JobID.FromHexString(HexString.ToUpperInvariant()));
        // as in Java
        Assert.Equal(1750826411, id.GetHashCode());
        Assert.Equal("00000000000000010000000000000002", new JobID(1, 2).ToString());
    }

    [Theory]
    [InlineData("")]
    [InlineData("fd72014d4c864993a2e5a9287b4a9c")]
    [InlineData("fd72014d4c864993a2e5a9287b4a9c5d5d")]
    [InlineData("fd72014d4c864993a2e5a9287b4a9c5x")]
    [InlineData("fd72014d-4c86-4993-a2e5-a9287b4a")]
    [InlineData(" d72014d4c864993a2e5a9287b4a9c5d")]
    [InlineData(null)]
    public void TestInvalidHexString(string? hexString)
    {
        var e = Assert.Throws<ArgumentException>(() => JobID.FromHexString(hexString!));

        Assert.Equal(
            "Cannot parse JobID from \"" + hexString + "\". The expected format is [0-9a-fA-F]{32}, e.g. "
                + "fd72014d4c864993a2e5a9287b4a9c5d.",
            e.Message);
        Assert.NotNull(e.InnerException);
    }

    [Fact]
    public void TestNotEqualToOtherID()
    {
        Assert.False(new JobID(1, 2).Equals(new AbstractID(1, 2)));
        Assert.False(new AbstractID(1, 2).Equals(new JobID(1, 2)));
    }
}
