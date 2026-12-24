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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>
/// Creates comparators for the fields that expressions such as <c>Customer.Name</c> refer to.
///
/// <para>PORT NOTE: the Java tests use <c>ExpressionKeys</c>, which is not ported yet.</para>
/// </summary>
internal static class ComparatorTestUtils
{
    public static TypeComparator<T> CreateComparator<T>(params string[] keys) =>
        CreateComparator<T>(Array.ConvertAll(keys, key => (key, true)));

    public static TypeComparator<T> CreateComparator<T>(params (string Expression, bool Ascending)[] keys)
    {
        var info = (CompositeType<T>)TypeInformation.Of<T>();
        (int Position, bool Ascending)[] fields = keys
            .SelectMany(
                key => info.GetFlatFields(key.Expression), (key, field) => (field.Position, key.Ascending))
            .ToArray();
        return info.CreateComparator(
            Array.ConvertAll(fields, field => field.Position),
            Array.ConvertAll(fields, field => field.Ascending),
            0,
            new ExecutionConfig());
    }
}
