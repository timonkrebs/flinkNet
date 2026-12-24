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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeInfo;

/// <summary>Tests for the <see cref="TypeInformation"/> class.</summary>
public class TypeInformationTest
{
    [Fact]
    public void TestOf()
    {
        TypeInformation<string> stringInfo = TypeInformation.Of<string>();
        Assert.Equal(BasicTypeInfo.StringTypeInfo, stringInfo);

        TypeInformation<Tuple3<string, double, bool>> tupleInfo =
            TypeInformation.Of<Tuple3<string, double, bool>>();
        Assert.Equal(
            new TupleTypeInfo<Tuple3<string, double, bool>>(
                BasicTypeInfo.StringTypeInfo, BasicTypeInfo.DoubleTypeInfo, BasicTypeInfo.BooleanTypeInfo),
            tupleInfo);
    }

    /// <summary>Java creates a generic type information, which uses Kryo.</summary>
    [Fact]
    public void TestOfUnsupportedType()
    {
        var exception = Assert.Throws<InvalidTypesException>(TypeInformation.Of<Queue<int>>);
        Assert.Contains(typeof(Queue<int>).ToString(), exception.Message);
    }
}
