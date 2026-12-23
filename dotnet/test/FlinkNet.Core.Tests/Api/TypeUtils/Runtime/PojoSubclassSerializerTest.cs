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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>A test for the <see cref="PojoSerializer{T}"/> of an abstract class.</summary>
public class PojoSubclassSerializerTest : SerializerTestBase<PojoSubclassSerializerTest.TestUserClassBase>
{
    protected override TypeSerializer<TestUserClassBase> CreateSerializer()
    {
        // only register one of the child classes
        var config = new SerializerConfigImpl();
        config.RegisterPojoType(typeof(TestUserClass1));
        TypeSerializer<TestUserClassBase> serializer =
            TypeInformation.Of<TestUserClassBase>().CreateSerializer(config);
        return Assert.IsType<PojoSerializer<TestUserClassBase>>(serializer);
    }

    protected override int ExpectedLength => -1;

    // the class is abstract
    protected override bool AllowNullInstances => true;

    protected override TestUserClassBase[] GetTestData() =>
    [
        new TestUserClass1 { Dumm1 = 1, Dumm2 = "foo", Dumm3 = 1L << 40 },
        new TestUserClass2 { Dumm1 = -2, Dumm2 = "bar", Dumm4 = 0.25f },
        new TestUserClass1 { Dumm1 = 3, Dumm2 = "bar", Dumm3 = -1 },
    ];

    [Fact]
    public void TestCreateInstance()
    {
        Assert.Null(CreateSerializer().CreateInstance());

        // the constructor of an abstract class can be public, but only subclasses can call it
        Assert.Null(
            TypeInformation.Of<AbstractClassWithPublicConstructor>()
                .CreateSerializer(new SerializerConfigImpl())
                .CreateInstance());
    }

    /// <summary>PORT NOTE: Java uses Kryo for a subclass that is no POJO.</summary>
    [Fact]
    public void TestSubclassThatIsNoPojo()
    {
        var exception = Assert.Throws<InvalidTypesException>(
            () => Write(CreateSerializer(), new TestUserClass3(1)));
        Assert.Contains($"type '{typeof(TestUserClass3)}': It cannot be used as a POJO", exception.Message);
    }

    /// <summary>The header says that the object is not of a subclass, which is not possible.</summary>
    [Fact]
    public void TestCorruptedData()
    {
        var exception = Assert.Throws<InvalidOperationException>(
            () => Read(CreateSerializer(), [2, 0, 0, 0, 0, 1, 1]));
        Assert.Equal($"Cannot instantiate {typeof(TestUserClassBase)}.", exception.Message);
    }

    // User code class for testing the serializer
    public abstract class TestUserClassBase
    {
        public int Dumm1;
        public string? Dumm2;

        public override bool Equals(object? obj) =>
            obj is TestUserClassBase other
                && GetType() == other.GetType()
                && Dumm1 == other.Dumm1
                && Dumm2 == other.Dumm2;

        public override int GetHashCode() => Dumm1;
    }

    public class TestUserClass1 : TestUserClassBase
    {
        public long Dumm3;

        public override bool Equals(object? obj) =>
            base.Equals(obj) && Dumm3 == ((TestUserClass1)obj!).Dumm3;

        public override int GetHashCode() => base.GetHashCode();
    }

    public class TestUserClass2 : TestUserClassBase
    {
        public float Dumm4;

        public override bool Equals(object? obj) =>
            base.Equals(obj) && Dumm4 == ((TestUserClass2)obj!).Dumm4;

        public override int GetHashCode() => base.GetHashCode();
    }

    public abstract class AbstractClassWithPublicConstructor
    {
        public int Id;

        public AbstractClassWithPublicConstructor() => Id = 1;
    }

    public class TestUserClass3(float dumm4) : TestUserClassBase
    {
        public float Dumm4 = dumm4;
    }
}
