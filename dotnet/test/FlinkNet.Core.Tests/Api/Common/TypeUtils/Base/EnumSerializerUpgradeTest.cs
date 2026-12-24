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

using FlinkNet.Api.Common.TypeUtils.Base;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Migration tests for <see cref="EnumSerializer{T}"/>.</summary>
public class EnumSerializerUpgradeTest : TypeSerializerUpgradeTestBase
{
    [Fact]
    public void TestIdenticalEnum() =>
        AssertUpgrade(
            new EnumSerializer<Version1.TestEnum>(),
            Version1.TestEnum.Emma,
            new EnumSerializer<Version2.TestEnum>(),
            Compatibility.AsIs,
            expectedData: Version2.TestEnum.Emma,
            newData: Version2.TestEnum.Paula);

    [Fact]
    public void TestReconfiguration() =>
        AssertUpgrade(
            new EnumSerializer<Version1.ReorderedEnum>(),
            Version1.ReorderedEnum.Emma,
            new EnumSerializer<Version2.ReorderedEnum>(),
            Compatibility.WithReconfiguredSerializer,
            expectedData: Version2.ReorderedEnum.Emma,
            newData: Version2.ReorderedEnum.Paula);

    private static class Version1
    {
        public enum TestEnum { Foo, Bar, Peter, Nathaniel, Emma, Paula }

        public enum ReorderedEnum { Foo, Bar, Peter, Nathaniel, Emma, Paula }
    }

    private static class Version2
    {
        public enum TestEnum { Foo, Bar, Peter, Nathaniel, Emma, Paula }

        public enum ReorderedEnum { Foo, Bar, Peter, Paula, Nathaniel, Emma }
    }
}
