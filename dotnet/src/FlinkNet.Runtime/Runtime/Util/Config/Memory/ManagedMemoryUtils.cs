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
using FlinkNet.Annotations;
using FlinkNet.Configuration;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Util.Config.Memory;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Utils for configuration and calculations related to managed memory and its various use
/// cases.</summary>
public static class ManagedMemoryUtils
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(ManagedMemoryUtils));

    private const int ManagedMemoryFractionScale = 16;

    /// <summary>Names of managed memory use cases, in the configuration of the weights.</summary>
    private static readonly (ManagedMemoryUseCase UseCase, string Name)[] UseCaseConsumerNames =
    [
        (ManagedMemoryUseCase.Operator, TaskManagerOptions.ManagedMemoryConsumerNameOperator),
        (ManagedMemoryUseCase.StateBackend, TaskManagerOptions.ManagedMemoryConsumerNameStateBackend),
        (ManagedMemoryUseCase.Python, TaskManagerOptions.ManagedMemoryConsumerNamePython),
    ];

    /// <summary>Returns the fraction of the managed memory of a slot that belongs to a fraction of a use
    /// case.</summary>
    /// <param name="useCase">The use case.</param>
    /// <param name="fractionOfUseCase">The fraction of the memory for this use case.</param>
    /// <param name="allUseCases">All use cases of the slot.</param>
    /// <param name="jobConfig">The configuration of the job.</param>
    /// <param name="clusterConfig">The configuration of the TaskManager.</param>
    /// <param name="stateBackendFromApplicationUsesManagedMemory">Whether the state backend of the
    /// application uses managed memory, or null if the application has none.</param>
    public static double ConvertToFractionOfSlot(
        ManagedMemoryUseCase useCase,
        double fractionOfUseCase,
        IReadOnlySet<ManagedMemoryUseCase> allUseCases,
        Configuration jobConfig,
        Configuration clusterConfig,
        bool? stateBackendFromApplicationUsesManagedMemory)
    {
        var config = new Configuration(clusterConfig);
        config.AddAll(jobConfig);

        bool stateBackendUsesManagedMemory =
            StateBackendLoader.StateBackendFromApplicationOrConfigOrDefaultUseManagedMemory(
                config, stateBackendFromApplicationUsesManagedMemory);

        if (useCase == ManagedMemoryUseCase.StateBackend && !stateBackendUsesManagedMemory)
        {
            return 0.0;
        }

        IReadOnlyDictionary<ManagedMemoryUseCase, int> allUseCaseWeights =
            GetManagedMemoryUseCaseWeightsFromConfig(clusterConfig);
        int totalWeights = allUseCases
            .Where(other => other != ManagedMemoryUseCase.StateBackend || stateBackendUsesManagedMemory)
            .Sum(other => allUseCaseWeights.GetValueOrDefault(other));
        int useCaseWeight = allUseCaseWeights.GetValueOrDefault(useCase);
        double useCaseFractionOfSlot =
            totalWeights > 0 ? GetFractionRoundedDown(useCaseWeight, totalWeights) : 0.0;

        return fractionOfUseCase * useCaseFractionOfSlot;
    }

    [VisibleForTesting]
    internal static IReadOnlyDictionary<ManagedMemoryUseCase, int> GetManagedMemoryUseCaseWeightsFromConfig(
        Configuration config)
    {
        IDictionary<string, string> configuredWeights =
            config.Get(TaskManagerOptions.ManagedMemoryConsumerWeights)!;
        var effectiveWeights = new Dictionary<ManagedMemoryUseCase, int>();

        foreach ((ManagedMemoryUseCase useCase, string name) in UseCaseConsumerNames)
        {
            if (!configuredWeights.TryGetValue(name, out string? configuredWeight))
            {
                Log.LogDebug(
                    "Managed memory consumer weight for {UseCase} is not configured. Jobs containing this "
                        + "type of managed memory consumers may fail due to not being able to allocate "
                        + "managed memory.",
                    name);
                continue;
            }

            int weight =
                int.Parse(configuredWeight, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
            if (weight < 0)
            {
                throw new IllegalConfigurationException(string.Create(
                    CultureInfo.InvariantCulture,
                    $"Managed memory weight should not be negative. Configured weight for {name} is "
                        + $"{weight}."));
            }

            if (weight == 0)
            {
                Log.LogDebug(
                    "Managed memory consumer weight for {UseCase} is configured to 0. Jobs containing this "
                        + "type of managed memory consumers may fail due to not being able to allocate "
                        + "managed memory.",
                    name);
            }

            effectiveWeights.Add(useCase, weight);
        }

        return effectiveWeights;
    }

    public static double GetFractionRoundedDown(long dividend, long divisor)
    {
        decimal fraction = decimal.Round(
            decimal.Divide(dividend, divisor), ManagedMemoryFractionScale, MidpointRounding.ToZero);

        // unlike the conversion of the number, reading its text always results in the nearest double
        return double.Parse(fraction.ToString(CultureInfo.InvariantCulture), CultureInfo.InvariantCulture);
    }

    public static void ValidateUseCaseWeightsNotConflict(
        IReadOnlyDictionary<ManagedMemoryUseCase, int> weights1,
        IReadOnlyDictionary<ManagedMemoryUseCase, int> weights2)
    {
        foreach ((ManagedMemoryUseCase useCase, int weight1) in weights1)
        {
            if (weights2.TryGetValue(useCase, out int weight2) && weight2 != weight1)
            {
                throw new InvalidOperationException(string.Create(
                    CultureInfo.InvariantCulture,
                    $"Conflict managed memory consumer weights for '{useCase}' were configured: '{weight1}' "
                        + $"and '{weight2}'."));
            }
        }
    }
}
