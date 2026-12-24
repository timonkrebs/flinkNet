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

using System.Reflection;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for the <see cref="PojoFieldAccessor{T, TValue}"/>.</summary>
public class PojoFieldAccessorTest
{
    [Fact]
    public void TestFields()
    {
        AssertAccess(nameof(TestPojo.Field), 5, canBeNull: false);
        AssertAccess(nameof(TestPojo.ReadOnlyField), 5, canBeNull: false);
        AssertAccess(nameof(TestPojo.NullableField), 5, canBeNull: true);
        AssertAccess(nameof(TestPojo.Text), "a", canBeNull: true);
        AssertAccess(nameof(TestPojo.Base), 1.5, canBeNull: false);

        // the type of the field can be more general than that of the value
        AssertAccess(nameof(TestPojo.Object), 5, canBeNull: true);
        AssertAccess(nameof(TestPojo.Object), "a", canBeNull: true);
        AssertAccess<IComparable>(nameof(TestPojo.Object), "a", canBeNull: true);
    }

    [Fact]
    public void TestProperties()
    {
        AssertAccess(nameof(TestPojo.Property), 5L, canBeNull: false);
        AssertAccess(nameof(TestPojo.InitOnlyProperty), "a", canBeNull: true);
        AssertAccess(nameof(TestPojo.NullableInitOnlyProperty), 5L, canBeNull: true);
        AssertAccess(nameof(TestPojo.ReadOnlyProperty), 'c', canBeNull: false);
    }

    private static void AssertAccess<TValue>(string name, TValue value, bool canBeNull)
    {
        MemberInfo member = typeof(TestPojo).GetMember(name).Single();
        FieldInfo field = TypeExtractor.GetDeclaredField(typeof(TestPojo), name)!;
        PojoFieldAccessor<TestPojo, TValue> accessor = PojoFieldAccessor<TestPojo, TValue>.ForField(field);
        var pojo = new TestPojo();

        accessor.Set(pojo, value);
        Assert.Equal(value, GetValue());
        Assert.True(accessor.TryGet(pojo, out TValue? result));
        Assert.Equal(value, result);

        Assert.Equal(canBeNull, accessor.TrySetNull(pojo));
        Assert.Equal(canBeNull ? null : value, GetValue());
        Assert.Equal(!canBeNull, accessor.TryGet(pojo, out result));
        Assert.Equal(canBeNull ? default : value, result);

        object? GetValue() =>
            member is PropertyInfo property ? property.GetValue(pojo) : ((FieldInfo)member).GetValue(pojo);
    }

    /// <summary>.NET converts an int to a long, but a POJO does not.</summary>
    [Fact]
    public void TestOtherTypes()
    {
        AssertMismatch<int>(nameof(TestPojo.Property), "System.Int64", "System.Int32");
        AssertMismatch<long>(nameof(TestPojo.Field), "System.Int32", "System.Int64");
        AssertMismatch<object>(nameof(TestPojo.Text), "System.String", "System.Object");

        static void AssertMismatch<TValue>(string name, string fieldType, string valueType)
        {
            FieldInfo field = TypeExtractor.GetDeclaredField(typeof(TestPojo), name)!;
            var exception = Assert.Throws<ArgumentException>(
                () => PojoFieldAccessor<TestPojo, TValue>.ForField(field));
            Assert.Equal(
                $"The field '{name}' of {typeof(TestPojo)} is of type {fieldType}, but its serializer or"
                    + $" comparator is for {valueType}.",
                exception.Message);
        }
    }

    public class BasePojo
    {
        public double Base;
    }

    public class TestPojo : BasePojo
    {
        public readonly int ReadOnlyField;
        public int Field;
        public int? NullableField;
        public string? Text;
        public object? Object;

        public long Property { get; set; }

        public string? InitOnlyProperty { get; init; }

        public long? NullableInitOnlyProperty { get; init; }

        public char ReadOnlyProperty { get; }
    }
}
