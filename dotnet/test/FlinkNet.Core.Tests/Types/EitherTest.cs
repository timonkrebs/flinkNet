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

using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Types;

/// <summary>Tests for <see cref="Either{TLeft, TRight}"/>. Java has none of its own.</summary>
public class EitherTest
{
    [Fact]
    public void TestLeft()
    {
        Either<string, int> left = Either.Left<string, int>("a");

        Assert.True(left.IsLeft);
        Assert.False(left.IsRight);
        Assert.Equal("a", left.GetLeft());
        Assert.Equal("Left(a)", left.ToString());
        var e = Assert.Throws<InvalidOperationException>(() => left.GetRight());
        Assert.Equal("Cannot retrieve Right value on a Left", e.Message);
    }

    [Fact]
    public void TestRight()
    {
        Either<string, int> right = Either.Right<string, int>(5);

        Assert.False(right.IsLeft);
        Assert.True(right.IsRight);
        Assert.Equal(5, right.GetRight());
        Assert.Equal("Right(5)", right.ToString());
        var e = Assert.Throws<InvalidOperationException>(() => right.GetLeft());
        Assert.Equal("Cannot retrieve Left value on a Right", e.Message);
    }

    [Fact]
    public void TestEqualsAndHashCode()
    {
        Assert.Equal(Either.Left<string, int>("a"), new Either<string, int>.Left("a"));
        Assert.NotEqual(Either.Left<string, int>("a"), Either.Left<string, int>("b"));
        Assert.Equal(Either.Right<string, int>(5), new Either<string, int>.Right(5));
        Assert.NotEqual(Either.Right<string, int>(5), Either.Right<string, int>(6));

        // the same value on the other side
        Assert.NotEqual(Either.Left<int, int>(5), Either.Right<int, int>(5));
        Assert.NotEqual(Either.Right<int, int>(5), Either.Left<int, int>(5));
        Assert.False(Either.Left<int, int>(5).Equals(5));
        Assert.False(Either.Left<int, int>(5).Equals(null));

        // these hash codes are those of Java
        Assert.Equal(97, Either.Left<string, int>("a").GetHashCode());
        Assert.Equal(5, Either.Right<string, int>(5).GetHashCode());
        Assert.Equal(1231, Either.Right<string, bool>(true).GetHashCode());

        // lists are equal if their elements are
        Assert.Equal(Either.Left<List<int>, int>([1, 2]), Either.Left<List<int>, int>([1, 2]));
        Assert.Equal(994, Either.Left<List<int>, int>([1, 2]).GetHashCode());
        Assert.Equal(Either.Left<double, int>(double.NaN), Either.Left<double, int>(double.NaN));
        Assert.NotEqual(Either.Left<double, int>(0.0), Either.Left<double, int>(-0.0));
    }

    [Fact]
    public void TestSetValue()
    {
        var left = new Either<string, int>.Left("a");
        left.Value = "b";
        Assert.Equal("b", left.GetLeft());
        Assert.Throws<ArgumentNullException>(() => left.Value = null!);
        Assert.Equal("b", left.Value);

        var right = new Either<string, int>.Right(5);
        right.Value = 6;
        Assert.Equal(6, right.GetRight());

        var text = new Either<int, string>.Right("a");
        Assert.Throws<ArgumentNullException>(() => text.Value = null!);
        Assert.Equal("a", text.Value);
    }

    [Fact]
    public void TestValueIsNotNull()
    {
        Assert.Throws<ArgumentNullException>(() => Either.Left<string, int>(null!));
        Assert.Throws<ArgumentNullException>(() => Either.Right<int, string>(null!));
        Assert.Throws<ArgumentNullException>(() => Either.Right<int, int?>(null));
    }

    /// <summary>The values are printed as in Java, and arrays with their elements.</summary>
    [Fact]
    public void TestToString()
    {
        Assert.Equal("Left(true)", Either.Left<bool, int[]>(true).ToString());
        Assert.Equal("Right([1, 2])", Either.Right<bool, int[]>([1, 2]).ToString());
        Assert.Equal("Left(Right(1.0))", Either.Left<Either<int, double>, int>(
            Either.Right<int, double>(1)).ToString());
    }

    /// <summary>The cases of a switch are complete, because there are no other subclasses.</summary>
    [Fact]
    public void TestPatternMatching()
    {
        Assert.Equal("a", Describe(Either.Left<string, int>("a")));
        Assert.Equal("number 5", Describe(Either.Right<string, int>(5)));

        static string Describe(Either<string, int> either) =>
            either switch
            {
                Either<string, int>.Left { Value: var text } => text,
                Either<string, int>.Right { Value: var number } => "number " + number,
                _ => throw new InvalidOperationException(),
            };
    }
}
