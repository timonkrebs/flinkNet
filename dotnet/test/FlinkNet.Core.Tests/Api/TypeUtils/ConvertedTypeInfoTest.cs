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

using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Tests.Api.Common.TypeUtils;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>Test for <see cref="ConvertedTypeInfo{T, TSerialized}"/>.</summary>
public class ConvertedTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
    [
        new ConvertedTypeInfo<int?, int>(BasicTypeInfo.IntTypeInfo),
        new ConvertedTypeInfo<List<int>, IList<int>>(new ListTypeInfo<int>()),
        new ConvertedTypeInfo<IEnumerable<int>, IList<int>>(new ListTypeInfo<int>()),
        // the same types with other type information
        new ConvertedTypeInfo<List<int>, IList<int>>(new NullableListTypeInfo<int>()),
    ];
}
