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

using System.Globalization;
using FlinkNet.Configuration;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Util.Config.Memory;
using Xunit;

namespace FlinkNet.Tests.Runtime.Util.Config.Memory;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for <see cref="ManagedMemoryUtils"/>.</summary>
public class ManagedMemoryUtilsTest
{
    private const double Delta = 0.000001;

    private const int PythonWeight = 222;

    private const int OperatorWeight = 333;
    private const int StateBackendWeight = 444;

    private const int TotalWeight = PythonWeight + OperatorWeight + StateBackendWeight;

    private static readonly HashSet<ManagedMemoryUseCase> AllUseCases =
        [ManagedMemoryUseCase.Operator, ManagedMemoryUseCase.StateBackend, ManagedMemoryUseCase.Python];

    private static readonly UnmodifiableConfiguration ConfigWithAllUseCases = CreateConfig(
        (TaskManagerOptions.ManagedMemoryConsumerNamePython, PythonWeight),
        (TaskManagerOptions.ManagedMemoryConsumerNameOperator, OperatorWeight),
        (TaskManagerOptions.ManagedMemoryConsumerNameStateBackend, StateBackendWeight));

    private static UnmodifiableConfiguration CreateConfig(params (string Consumer, int Weight)[] weights)
    {
        var config = new Configuration();
        config.Set(
            TaskManagerOptions.ManagedMemoryConsumerWeights,
            weights.ToDictionary(
                weight => weight.Consumer,
                weight => weight.Weight.ToString(CultureInfo.InvariantCulture)));
        return new UnmodifiableConfiguration(config);
    }

    [Fact]
    public void TestGetWeightsFromConfig()
    {
        var expectedWeights = new Dictionary<ManagedMemoryUseCase, int>
        {
            [ManagedMemoryUseCase.Operator] = OperatorWeight,
            [ManagedMemoryUseCase.StateBackend] = StateBackendWeight,
            [ManagedMemoryUseCase.Python] = PythonWeight,
        };

        Assert.Equal(
            expectedWeights,
            ManagedMemoryUtils.GetManagedMemoryUseCaseWeightsFromConfig(ConfigWithAllUseCases));
    }

    [Fact]
    public void TestGetWeightsFromConfigFailNegativeWeight()
    {
        UnmodifiableConfiguration config =
            CreateConfig((TaskManagerOptions.ManagedMemoryConsumerNameOperator, -123));

        var exception = Assert.Throws<IllegalConfigurationException>(
            () => ManagedMemoryUtils.GetManagedMemoryUseCaseWeightsFromConfig(config));

        Assert.Equal(
            "Managed memory weight should not be negative. Configured weight for OPERATOR is -123.",
            exception.Message);
    }

    /// <summary>Not in Java: consumers with the weight zero don't get any memory.</summary>
    [Fact]
    public void TestWeightOfZero()
    {
        UnmodifiableConfiguration config = CreateConfig(
            (TaskManagerOptions.ManagedMemoryConsumerNameOperator, 0),
            (TaskManagerOptions.ManagedMemoryConsumerNamePython, 1));

        Assert.Equal(0.0, GetFraction(ManagedMemoryUseCase.Operator));
        Assert.Equal(1.0, GetFraction(ManagedMemoryUseCase.Python));

        double GetFraction(ManagedMemoryUseCase useCase) => ManagedMemoryUtils.ConvertToFractionOfSlot(
            useCase, 1.0, AllUseCases, new Configuration(), config, true);
    }

    /// <summary>Not in Java: without a state backend of the application, the configuration of the job decides
    /// whether state needs managed memory.</summary>
    [Fact]
    public void TestStateBackendOfTheJobConfiguration()
    {
        var clusterConfig = new Configuration(ConfigWithAllUseCases);
        clusterConfig.Set(StateBackendOptions.StateBackend, "rocksdb");
        var jobConfig = new Configuration();

        Assert.Equal(1.0 * StateBackendWeight / TotalWeight, GetFraction(), Delta);
        jobConfig.Set(StateBackendOptions.StateBackend, "hashmap");
        Assert.Equal(0.0, GetFraction());

        double GetFraction() => ManagedMemoryUtils.ConvertToFractionOfSlot(
            ManagedMemoryUseCase.StateBackend, 1.0, AllUseCases, jobConfig, clusterConfig, null);
    }

    [Fact]
    public void TestConvertToFractionOfSlot()
    {
        const double fractionOfUseCase = 0.3;

        double fractionOfSlot = ManagedMemoryUtils.ConvertToFractionOfSlot(
            ManagedMemoryUseCase.Operator,
            fractionOfUseCase,
            AllUseCases,
            new Configuration(),
            ConfigWithAllUseCases,
            true);

        Assert.Equal(fractionOfUseCase * OperatorWeight / TotalWeight, fractionOfSlot, Delta);
    }

    [Fact]
    public void TestConvertToFractionOfSlotWeightNotConfigured()
    {
        double fractionOfSlot = ManagedMemoryUtils.ConvertToFractionOfSlot(
            ManagedMemoryUseCase.Operator, 0.3, AllUseCases, new Configuration(), CreateConfig(), true);

        Assert.Equal(0.0, fractionOfSlot, Delta);
    }

    [Fact]
    public void TestConvertToFractionOfSlotStateBackendUseManagedMemory() =>
        TestConvertToFractionOfSlotGivenWhetherStateBackendUsesManagedMemory(
            true,
            1.0 * OperatorWeight / TotalWeight,
            1.0 * StateBackendWeight / TotalWeight,
            1.0 * PythonWeight / TotalWeight);

    [Fact]
    public void TestConvertToFractionOfSlotStateBackendNotUserManagedMemory()
    {
        const int totalWeight = OperatorWeight + PythonWeight;
        TestConvertToFractionOfSlotGivenWhetherStateBackendUsesManagedMemory(
            false, 1.0 * OperatorWeight / totalWeight, 0.0, 1.0 * PythonWeight / totalWeight);
    }

    private static void TestConvertToFractionOfSlotGivenWhetherStateBackendUsesManagedMemory(
        bool stateBackendUsesManagedMemory,
        double expectedOperatorFractionOfSlot,
        double expectedStateFractionOfSlot,
        double expectedPythonFractionOfSlot)
    {
        Assert.Equal(expectedOperatorFractionOfSlot, GetFraction(ManagedMemoryUseCase.Operator), Delta);
        Assert.Equal(expectedStateFractionOfSlot, GetFraction(ManagedMemoryUseCase.StateBackend), Delta);
        Assert.Equal(expectedPythonFractionOfSlot, GetFraction(ManagedMemoryUseCase.Python), Delta);

        double GetFraction(ManagedMemoryUseCase useCase) =>
            ManagedMemoryUtils.ConvertToFractionOfSlot(
                useCase,
                1.0,
                AllUseCases,
                new Configuration(),
                ConfigWithAllUseCases,
                stateBackendUsesManagedMemory);
    }

    [Fact]
    public void TestUseCaseWeightsConfiguredWithConsistentValue()
    {
        var existingWeights =
            new Dictionary<ManagedMemoryUseCase, int> { [ManagedMemoryUseCase.Operator] = 123 };
        var newWeights = new Dictionary<ManagedMemoryUseCase, int>
        {
            [ManagedMemoryUseCase.Operator] = 123,
            [ManagedMemoryUseCase.StateBackend] = 456,
        };

        ManagedMemoryUtils.ValidateUseCaseWeightsNotConflict(existingWeights, newWeights);
    }

    [Fact]
    public void TestUseCaseWeightsConfiguredWithConflictValue()
    {
        var existingWeights =
            new Dictionary<ManagedMemoryUseCase, int> { [ManagedMemoryUseCase.Operator] = 123 };
        var newWeights = new Dictionary<ManagedMemoryUseCase, int> { [ManagedMemoryUseCase.Operator] = 456 };

        Assert.Throws<InvalidOperationException>(
            () => ManagedMemoryUtils.ValidateUseCaseWeightsNotConflict(existingWeights, newWeights));
    }

    /// <summary>Not in Java: the same doubles as Java's <c>BigDecimal</c> with 16 digits, rounded
    /// down.</summary>
    [Theory]
    [InlineData(1, 3, 0.3333333333333333)]
    [InlineData(2, 3, 0.6666666666666666)]
    [InlineData(333, 999, 0.3333333333333333)]
    [InlineData(1, 7, 0.1428571428571428)]
    [InlineData(1, 1, 1.0)]
    [InlineData(0, 5, 0.0)]
    [InlineData(1, long.MaxValue, 0.0)]
    [InlineData(long.MaxValue - 1, long.MaxValue, 0.9999999999999999)]
    public void TestFractionIsRoundedDown(long dividend, long divisor, double expected) =>
        Assert.Equal(expected, ManagedMemoryUtils.GetFractionRoundedDown(dividend, divisor));
}
