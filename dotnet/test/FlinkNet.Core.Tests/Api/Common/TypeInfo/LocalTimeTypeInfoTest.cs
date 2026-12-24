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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeInfo;

/// <summary>Test for <see cref="LocalTimeTypeInfo{T}"/>.</summary>
public class LocalTimeTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
    [
        LocalTimeTypeInfo.LocalDate,
        LocalTimeTypeInfo.LocalTime,
        LocalTimeTypeInfo.LocalDateTime,
    ];

    [Fact]
    public void TestProperties()
    {
        Check(LocalTimeTypeInfo.LocalDate, "DateOnly");
        Check(LocalTimeTypeInfo.LocalTime, "TimeOnly");
        Check(LocalTimeTypeInfo.LocalDateTime, "DateTime");

        static void Check<T>(LocalTimeTypeInfo<T> typeInfo, string name)
        {
            // unlike the types in BasicTypeInfo, also in Java
            Assert.False(typeInfo.IsBasicType);
            Assert.False(typeInfo.IsTupleType);
            Assert.True(typeInfo.IsKeyType);
            Assert.Equal(1, typeInfo.Arity);
            Assert.Equal(1, typeInfo.TotalFields);
            Assert.Equal(typeof(T), typeInfo.TypeClass);
            Assert.Equal(name, typeInfo.ToString());
            Assert.Same(typeInfo, LocalTimeTypeInfo.GetInfoFor<T>());
        }
    }

    [Fact]
    public void TestGetInfoForOtherType()
    {
        Assert.Null(LocalTimeTypeInfo.GetInfoFor<DateTimeOffset>());
        Assert.Null(LocalTimeTypeInfo.GetInfoFor<int>());
    }

    [Fact]
    public void TestSerializerAndComparator()
    {
        Check<LocalDateSerializer, LocalDateComparator, DateOnly>(
            LocalTimeTypeInfo.LocalDate, new(2026, 12, 24), new(2026, 12, 25));
        Check<LocalTimeSerializer, LocalTimeComparator, TimeOnly>(
            LocalTimeTypeInfo.LocalTime, new(10, 15), new(10, 16));
        Check<LocalDateTimeSerializer, LocalDateTimeComparator, DateTime>(
            LocalTimeTypeInfo.LocalDateTime, new(2026, 12, 24), new(2026, 12, 25));

        static void Check<TSerializer, TComparator, T>(LocalTimeTypeInfo<T> typeInfo, T smaller, T larger)
        {
            var config = new ExecutionConfig();
            TypeComparator<T> ascending = typeInfo.CreateComparator(true, config);

            Assert.IsType<TSerializer>(typeInfo.CreateSerializer(config.SerializerConfig));
            Assert.IsType<TComparator>(ascending);
            Assert.True(ascending.Compare(smaller, larger) < 0);
            Assert.True(typeInfo.CreateComparator(false, config).Compare(smaller, larger) > 0);
            // a comparator keeps the reference it compares with, so it must not be shared
            Assert.NotSame(ascending, typeInfo.CreateComparator(true, config));
        }
    }
}
