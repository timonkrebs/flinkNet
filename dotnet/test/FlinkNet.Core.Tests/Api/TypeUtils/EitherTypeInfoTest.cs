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

using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>Test for <see cref="EitherTypeInfo{TLeft, TRight}"/>.</summary>
public class EitherTypeInfoTest : TypeInformationTestBase
{
    private static readonly ListTypeInfo<int> ListType = new(BasicTypeInfo.IntTypeInfo);

    private static readonly NullableListTypeInfo<int> NullableListType = new(BasicTypeInfo.IntTypeInfo);

    protected override TypeInformation[] GetTestData() =>
    [
        new EitherTypeInfo<int, string>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo),
        new EitherTypeInfo<int, Tuple2<double, long>>(
            BasicTypeInfo.IntTypeInfo,
            new TupleTypeInfo<Tuple2<double, long>>(
                BasicTypeInfo.DoubleTypeInfo, BasicTypeInfo.LongTypeInfo)),
        // the same types with other type information
        new EitherTypeInfo<int, IList<int>>(BasicTypeInfo.IntTypeInfo, ListType),
        new EitherTypeInfo<int, IList<int>>(BasicTypeInfo.IntTypeInfo, NullableListType),
        new EitherTypeInfo<IList<int>, int>(ListType, BasicTypeInfo.IntTypeInfo),
        new EitherTypeInfo<IList<int>, int>(NullableListType, BasicTypeInfo.IntTypeInfo),
    ];

    // --- not in the Java test ---

    [Fact]
    public void TestProperties()
    {
        var typeInfo = new EitherTypeInfo<int, string>(
            BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);

        Assert.False(typeInfo.IsBasicType);
        Assert.False(typeInfo.IsTupleType);
        Assert.False(typeInfo.IsKeyType);
        Assert.Equal(1, typeInfo.Arity);
        Assert.Equal(1, typeInfo.TotalFields);
        Assert.Equal(typeof(Either<int, string>), typeInfo.TypeClass);
        Assert.Equal(BasicTypeInfo.IntTypeInfo, typeInfo.LeftType);
        Assert.Equal(BasicTypeInfo.StringTypeInfo, typeInfo.RightType);
        Assert.Equal("Either <Int32, String>", typeInfo.ToString());

        IReadOnlyDictionary<string, TypeInformation?> parameters = typeInfo.GetGenericParameters();
        Assert.Equal(2, parameters.Count);
        Assert.Equal(BasicTypeInfo.IntTypeInfo, parameters["TLeft"]);
        Assert.Equal(BasicTypeInfo.StringTypeInfo, parameters["TRight"]);

        var same = new EitherTypeInfo<int, string>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);
        Assert.Equal(typeInfo, same);
        Assert.Equal(typeInfo.GetHashCode(), same.GetHashCode());

        Assert.Equal(
            new EitherSerializer<int, string>(IntSerializer.Instance, StringSerializer.Instance),
            typeInfo.CreateSerializer(new SerializerConfigImpl()));
    }

    [Fact]
    public void TestTypesAreRequired()
    {
        Assert.Throws<ArgumentNullException>(
            () => new EitherTypeInfo<int, string>(null!, BasicTypeInfo.StringTypeInfo));
        Assert.Throws<ArgumentNullException>(
            () => new EitherTypeInfo<int, string>(BasicTypeInfo.IntTypeInfo, null!));
    }
}
