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
using Xunit;

namespace FlinkNet.Tests.Api.Common;

public class ApplicationIDTest
{
    private const string HexString = "fd72014d4c864993a2e5a9287b4a9c5d";

    [Fact]
    public void TestConvertToByteArray()
    {
        ApplicationID id = ApplicationID.Generate();

        Assert.Equal(id, ApplicationID.FromByteArray(id.GetBytes()));
        Assert.Equal(id, new ApplicationID(id.LowerPart, id.UpperPart));
        Assert.NotEqual(id, new ApplicationID());
    }

    [Fact]
    public void TestConvertToHexString()
    {
        Assert.Equal(HexString, ApplicationID.FromHexString(HexString).ToHexString());

        var e = Assert.Throws<ArgumentException>(() => ApplicationID.FromHexString("fd72"));
        Assert.StartsWith("Cannot parse ApplicationID from \"fd72\".", e.Message);
    }
}
