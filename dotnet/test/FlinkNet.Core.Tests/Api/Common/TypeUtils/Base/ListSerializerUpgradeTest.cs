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

/// <summary>Migration tests for the <see cref="ListSerializer{T}"/>.</summary>
public class ListSerializerUpgradeTest : TypeSerializerUpgradeTestBase
{
    [Fact]
    public void TestListSerializer() =>
        AssertUpgrade<IList<string>, IList<string>>(
            new ListSerializer<string>(StringSerializer.Instance),
            new List<string> { "Apache", "Flink" },
            new ListSerializer<string>(StringSerializer.Instance),
            Compatibility.AsIs,
            expectedData: new List<string> { "Apache", "Flink" },
            newData: new List<string> { "" });
}
