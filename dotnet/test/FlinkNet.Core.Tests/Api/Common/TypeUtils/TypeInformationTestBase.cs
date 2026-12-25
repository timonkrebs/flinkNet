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
using FlinkNet.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>
/// Abstract test base for type information (port of Flink's <c>TypeInformationTestBase</c>).
///
/// <para>PORT NOTE: Java also tests that type information can be serialized with Java
/// serialization, and that it implements <c>hashCode</c> and <c>equals</c>, which the compiler
/// enforces here.</para>
/// </summary>
public abstract class TypeInformationTestBase
{
    /// <summary>Returns type information objects that all differ from each other.</summary>
    protected abstract TypeInformation[] GetTestData();

    [Fact]
    public void TestHashcodeAndEquals()
    {
        TypeInformation[] testData = GetTestData();
        var unrelatedTypeInfo = new UnrelatedTypeInfo();

        foreach (TypeInformation typeInfo in testData)
        {
            // compare among test data
            foreach (TypeInformation otherTypeInfo in testData)
            {
                if (ReferenceEquals(typeInfo, otherTypeInfo))
                {
                    Assert.Equal(typeInfo.GetHashCode(), otherTypeInfo.GetHashCode());
                    Assert.True(typeInfo.Equals(otherTypeInfo), "Equals() is false for same object.");
                }
                else
                {
                    Assert.False(typeInfo.Equals(otherTypeInfo), "Equals() returned true for different objects.");
                }
            }

            // compare with unrelated type
            Assert.False(
                typeInfo.CanEqual(unrelatedTypeInfo),
                "Type information allows to compare with unrelated type.");
            Assert.False(typeInfo.Equals(unrelatedTypeInfo));
            Assert.False(typeInfo.Equals(null));
        }
    }

    [Fact]
    public virtual void TestGetTotalFields() =>
        Assert.All(
            GetTestData(),
            typeInfo => Assert.True(typeInfo.TotalFields > 0, "Number of total fields must be at least 1"));

    private sealed class UnrelatedTypeInfo : TypeInformation<object>
    {
        public override bool IsBasicType => false;

        public override bool IsTupleType => false;

        public override int Arity => 0;

        public override int TotalFields => 0;

        public override Type TypeClass => typeof(object);

        public override bool IsKeyType => false;

        public override TypeSerializer<object> CreateSerializer(ISerializerConfig config) =>
            throw new NotSupportedException();

        public override string ToString() => "unrelated";

        public override bool Equals(object? obj) => false;

        public override int GetHashCode() => 0;

        public override bool CanEqual(object obj) => false;
    }
}
