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

using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Util;

public class OptionalFailureTest
{
    [Fact]
    public void TestValue()
    {
        OptionalFailure<int> success = OptionalFailure<int>.CreateFrom(() => 5);

        Assert.False(success.IsFailure);
        Assert.Equal(5, success.Get());
        Assert.Equal(5, success.GetUnchecked());
        Assert.Throws<InvalidOperationException>(success.GetFailureCause);
        Assert.Equal("OptionalFailure{value=5, failureCause=null}", success.ToString());
    }

    /// <summary>In Java, a null value can be stored, but not returned.</summary>
    [Fact]
    public void TestNullValue()
    {
        OptionalFailure<string?> success = OptionalFailure<string?>.Of(null);

        Assert.False(success.IsFailure);
        Assert.Null(success.Get());
        Assert.Null(success.GetUnchecked());
    }

    [Fact]
    public void TestFailure()
    {
        var cause = new IOException("disk full");
        OptionalFailure<int> failure = OptionalFailure<int>.CreateFrom(() => throw cause);

        Assert.True(failure.IsFailure);
        Assert.Same(cause, failure.GetFailureCause());
        Assert.Same(cause, Assert.Throws<FlinkException>(() => failure.Get()).InnerException);
        Assert.Same(cause, Assert.Throws<FlinkRuntimeException>(() => failure.GetUnchecked()).InnerException);
        Assert.Equal(
            "OptionalFailure{value=null, failureCause=System.IO.IOException: disk full}", failure.ToString());
        Assert.Throws<ArgumentNullException>(() => OptionalFailure<int>.OfFailure(null!));
    }

    [Fact]
    public void TestEquality()
    {
        var cause = new IOException("disk full");

        Assert.Equal(OptionalFailure<int>.Of(5), OptionalFailure<int>.Of(5));
        Assert.Equal(OptionalFailure<int>.Of(5).GetHashCode(), OptionalFailure<int>.Of(5).GetHashCode());
        Assert.NotEqual(OptionalFailure<int>.Of(5), OptionalFailure<int>.Of(6));
        Assert.Equal(OptionalFailure<int>.OfFailure(cause), OptionalFailure<int>.OfFailure(cause));
        Assert.NotEqual(OptionalFailure<int>.Of(0), OptionalFailure<int>.OfFailure(cause));
        Assert.NotEqual(
            OptionalFailure<int>.OfFailure(cause),
            OptionalFailure<int>.OfFailure(new IOException("disk full")));
    }
}
