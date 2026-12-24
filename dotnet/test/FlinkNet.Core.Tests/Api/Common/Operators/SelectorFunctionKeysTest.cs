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

using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Functions;
using FlinkNet.Api.Tuples;
using Xunit;
using static FlinkNet.Tests.Api.Common.Operators.ExpressionKeysTest;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Tests.Api.Common.Operators;

public class SelectorFunctionKeysTest
{
    [Fact]
    public void TestAreCompatible1()
    {
        var k1 = new SelectorFunctionKeys<Pojo2, string>(
            new KeySelector1(), TypeInformation.Of<Pojo2>(), BasicTypeInfo.StringTypeInfo);
        var k2 = new SelectorFunctionKeys<Tuple2<int, string>, string>(
            new KeySelector2(), TypeInformation.Of<Tuple2<int, string>>(), BasicTypeInfo.StringTypeInfo);

        Assert.True(k1.AreCompatible(k2));
        Assert.True(k2.AreCompatible(k1));
    }

    [Fact]
    public void TestAreCompatible2()
    {
        var kt = TypeInformation.Of<Tuple2<int, string>>();
        var k1 = new SelectorFunctionKeys<PojoWithMultiplePojos, Tuple2<int, string>>(
            new KeySelector3(), TypeInformation.Of<PojoWithMultiplePojos>(), kt);
        var k2 = new SelectorFunctionKeys<Tuple3<long, Pojo1, int>, Tuple2<int, string>>(
            new KeySelector4(), TypeInformation.Of<Tuple3<long, Pojo1, int>>(), kt);

        Assert.True(k1.AreCompatible(k2));
        Assert.True(k2.AreCompatible(k1));
    }

    [Fact]
    public void TestAreCompatible3()
    {
        var ek1 = new ExpressionKeys<string>("*", BasicTypeInfo.StringTypeInfo);
        var sk2 = new SelectorFunctionKeys<Pojo2, string>(
            new KeySelector1(), TypeInformation.Of<Pojo2>(), BasicTypeInfo.StringTypeInfo);

        Assert.True(sk2.AreCompatible(ek1));
    }

    [Fact]
    public void TestAreCompatible4()
    {
        var ek1 = new ExpressionKeys<Tuple3<string, long, int>>(
            [2, 0], TypeInformation.Of<Tuple3<string, long, int>>());
        var sk2 = new SelectorFunctionKeys<PojoWithMultiplePojos, Tuple2<int, string>>(
            new KeySelector3(),
            TypeInformation.Of<PojoWithMultiplePojos>(),
            TypeInformation.Of<Tuple2<int, string>>());

        Assert.True(sk2.AreCompatible(ek1));
    }

    [Fact]
    public void TestOriginalTypes1()
    {
        var k = new SelectorFunctionKeys<Tuple2<int, string>, string>(
            new KeySelector2(), TypeInformation.Of<Tuple2<int, string>>(), BasicTypeInfo.StringTypeInfo);

        Assert.Equal([BasicTypeInfo.StringTypeInfo], k.GetOriginalKeyFieldTypes());
    }

    [Fact]
    public void TestOriginalTypes2()
    {
        var t1 = TypeInformation.Of<Tuple2<int, string>>();
        var sk = new SelectorFunctionKeys<PojoWithMultiplePojos, Tuple2<int, string>>(
            new KeySelector3(), TypeInformation.Of<PojoWithMultiplePojos>(), t1);

        Assert.Equal([t1], sk.GetOriginalKeyFieldTypes());
    }

    // ------------------------------------------------------------------------

    [Fact]
    public void TestBasicKeyType()
    {
        var keys = new SelectorFunctionKeys<Pojo2, string>(
            new KeySelector1(), TypeInformation.Of<Pojo2>(), BasicTypeInfo.StringTypeInfo);

        Assert.Equal(1, keys.NumberOfKeyFields);
        Assert.Equal(new[] { 0 }, keys.ComputeLogicalKeyPositions());
        Assert.Equal([BasicTypeInfo.StringTypeInfo], keys.GetKeyFieldTypes());
    }

    [Fact]
    public void TestLambdaExpression()
    {
        var inputType = TypeInformation.Of<PojoWithMultiplePojos>();
        var keyType = TypeInformation.Of<Tuple2<int?, string?>>();

        var keys = new SelectorFunctionKeys<PojoWithMultiplePojos, Tuple2<int?, string?>>(
            pojo => new(pojo.I0, pojo.P1!.B), inputType, keyType);

        Assert.Equal(
            new(7, "b"), keys.KeyExtractor.GetKey(new() { I0 = 7, P1 = new Pojo1 { A = "a", B = "b" } }));
        Assert.Same(inputType, keys.InputType);
        Assert.Same(keyType, keys.KeyType);
        Assert.Equal(new[] { 0, 1 }, keys.ComputeLogicalKeyPositions());
        Assert.Equal([BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo], keys.GetKeyFieldTypes());
        Assert.Equal("Key function (Type: Tuple2<Int32, String>)", keys.ToString());
    }

    [Fact]
    public void TestInvalidArguments()
    {
        var inputType = TypeInformation.Of<Pojo2>();
        var selector = new KeySelector1();

        Assert.Throws<ArgumentNullException>(
            () => new SelectorFunctionKeys<Pojo2, string>(
                (IKeySelector<Pojo2, string>)null!, inputType, BasicTypeInfo.StringTypeInfo));
        Assert.Throws<ArgumentNullException>(
            () => new SelectorFunctionKeys<Pojo2, string>(
                (Func<Pojo2, string>)null!, inputType, BasicTypeInfo.StringTypeInfo));
        Assert.Throws<ArgumentNullException>(
            () => new SelectorFunctionKeys<Pojo2, string>(selector, null!, BasicTypeInfo.StringTypeInfo));
        Assert.Throws<ArgumentNullException>(
            () => new SelectorFunctionKeys<Pojo2, string>(selector, inputType, null!));
    }

    [Fact]
    public void TestKeyTypeThatIsNoKey()
    {
        var e = Assert.Throws<InvalidProgramException>(
            () => new SelectorFunctionKeys<Pojo2, List<string>>(
                new KeySelector5(), TypeInformation.Of<Pojo2>(), TypeInformation.Of<List<string>>()));
        Assert.Equal(
            $"Return type NullableList<String> of KeySelector {typeof(KeySelector5)} is not a valid key type",
            e.Message);
    }

    // ------------------------------------------------------------------------

    public class KeySelector1 : IKeySelector<Pojo2, string>
    {
        public string GetKey(Pojo2 v) => v.B2!;
    }

    public class KeySelector2 : IKeySelector<Tuple2<int, string>, string>
    {
        public string GetKey(Tuple2<int, string> v) => v.F1!;
    }

    public class KeySelector3 : IKeySelector<PojoWithMultiplePojos, Tuple2<int, string>>
    {
        public Tuple2<int, string> GetKey(PojoWithMultiplePojos v) => new(v.I0!.Value, v.P1!.B!);
    }

    public class KeySelector4 : IKeySelector<Tuple3<long, Pojo1, int>, Tuple2<int, string>>
    {
        public Tuple2<int, string> GetKey(Tuple3<long, Pojo1, int> v) => new(v.F2, v.F1!.A!);
    }

    private sealed class KeySelector5 : IKeySelector<Pojo2, List<string>>
    {
        public List<string> GetKey(Pojo2 v) => [v.A2!];
    }
}
