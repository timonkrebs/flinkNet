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
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.Operators.Util;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Operators.Util;

/// <summary>Tests for <see cref="OperatorValidationUtils"/>, which Java has none for.</summary>
public class OperatorValidationUtilsTest
{
    [Theory]
    [InlineData(1, true, true)]
    [InlineData(int.MaxValue, true, true)]
    [InlineData(ExecutionConfig.ParallelismDefault, true, true)]
    [InlineData(0, true, false)]
    [InlineData(-2, true, false)]
    [InlineData(1, false, true)]
    [InlineData(2, false, false)]
    [InlineData(ExecutionConfig.ParallelismDefault, false, false)]
    public void TestValidateParallelism(int parallelism, bool canBeParallel, bool isValid) =>
        AssertValid(isValid, () => OperatorValidationUtils.ValidateParallelism(parallelism, canBeParallel));

    [Theory]
    [InlineData(1, 1, true, true)]
    [InlineData(2, 1, true, false)]
    [InlineData(128, 128, true, true)]
    [InlineData(129, 128, true, false)]
    [InlineData(0, 128, true, false)]
    [InlineData(-1, 128, true, false)]
    [InlineData(1, 128, false, true)]
    [InlineData(2, 128, false, false)]
    public void TestValidateMaxParallelism(
        int maxParallelism, int upperBound, bool canBeParallel, bool isValid) =>
        AssertValid(
            isValid,
            () => OperatorValidationUtils.ValidateMaxParallelism(maxParallelism, upperBound, canBeParallel));

    [Fact]
    public void TestValidateMaxParallelismWithoutUpperBound()
    {
        OperatorValidationUtils.ValidateMaxParallelism(int.MaxValue);
        OperatorValidationUtils.ValidateMaxParallelism(int.MaxValue, true);
        OperatorValidationUtils.ValidateMaxParallelism(1, false);
        Assert.Throws<ArgumentException>(() => OperatorValidationUtils.ValidateMaxParallelism(2, false));
    }

    [Fact]
    public void TestValidateResources()
    {
        OperatorValidationUtils.ValidateResources(ResourceSpec.Unknown);
        Assert.Throws<ArgumentNullException>(() => OperatorValidationUtils.ValidateResources(null!));
    }

    [Fact]
    public void TestValidateMinAndPreferredResources()
    {
        ResourceSpec small = ResourceSpec.NewBuilder(1, 100).Build();
        ResourceSpec large = ResourceSpec.NewBuilder(2, 100).Build();

        OperatorValidationUtils.ValidateMinAndPreferredResources(small, small);
        OperatorValidationUtils.ValidateMinAndPreferredResources(small, large);
        OperatorValidationUtils.ValidateMinAndPreferredResources(ResourceSpec.Unknown, ResourceSpec.Unknown);
        Assert.Throws<ArgumentException>(
            () => OperatorValidationUtils.ValidateMinAndPreferredResources(large, small));
        Assert.Throws<ArgumentException>(
            () => OperatorValidationUtils.ValidateMinAndPreferredResources(ResourceSpec.Unknown, large));
        Assert.Throws<ArgumentException>(
            () => OperatorValidationUtils.ValidateMinAndPreferredResources(small, ResourceSpec.Unknown));
    }

    private static void AssertValid(bool isValid, Action validate)
    {
        if (isValid)
        {
            validate();
        }
        else
        {
            Assert.Throws<ArgumentException>(validate);
        }
    }
}
