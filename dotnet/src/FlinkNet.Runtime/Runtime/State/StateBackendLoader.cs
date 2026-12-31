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

using FlinkNet.Configuration;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>This class contains utility methods to load state backends from configurations.</summary>
public static class StateBackendLoader
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(StateBackendLoader));

    // ------------------------------------------------------------------------
    //  Configuration shortcut names
    // ------------------------------------------------------------------------

    /// <summary>The shortcut configuration name of the HashMap state backend</summary>
    public const string HashMapStateBackendName = "hashmap";

    /// <summary>The shortcut configuration name for the RocksDB State Backend</summary>
    public const string RocksDBStateBackendName = "rocksdb";

    /// <summary>The shortcut configuration name for the ForSt State Backend</summary>
    public const string ForStStateBackendName = "forst";

    // ------------------------------------------------------------------------
    //  Loading the state backend from a configuration
    // ------------------------------------------------------------------------

    /// <summary>
    /// Loads the unwrapped state backend from the configuration, from the parameter
    /// '<see cref="StateBackendOptions.StateBackend"/>'.
    ///
    /// <para>The state backends can be specified either via their shortcut name, or via the class name of a
    /// <see cref="IStateBackendFactory{T}"/>, such as <c>Example.MyFactory, Example</c>. If a
    /// StateBackendFactory class name is specified, the factory is instantiated (via its zero-argument
    /// constructor) and its CreateFromConfig method is called.</para>
    ///
    /// <para>PORT NOTE: the state backends <see cref="RocksDBStateBackendName"/> and
    /// <see cref="ForStStateBackendName"/>, which keep state on disk, are missing.</para>
    /// </summary>
    /// <param name="config">The configuration to load the state backend from</param>
    /// <param name="logger">Optionally, a logger to log actions to (may be null)</param>
    /// <returns>The instantiated state backend.</returns>
    /// <exception cref="DynamicCodeLoadingException">Thrown if a state backend factory is configured and the
    /// factory class was not found or the factory could not be instantiated</exception>
    /// <exception cref="IllegalConfigurationException">May be thrown by the StateBackendFactory when creating
    /// / configuring the state backend in the factory</exception>
    /// <exception cref="IOException">May be thrown by the StateBackendFactory when instantiating the state
    /// backend</exception>
    public static IStateBackend LoadStateBackendFromConfig(IReadableConfig config, ILogger? logger)
    {
        ArgumentNullException.ThrowIfNull(config);

        string backendName = config.Get(StateBackendOptions.StateBackend)!;
        switch (backendName.ToLowerInvariant())
        {
            case HashMapStateBackendName:
                HashMapStateBackend hashMapStateBackend =
                    new HashMapStateBackendFactory().CreateFromConfig(config);
                logger?.LogInformation(
                    "State backend is set to heap memory {StateBackend}", hashMapStateBackend);
                return hashMapStateBackend;

            case RocksDBStateBackendName or ForStStateBackendName:
                throw new DynamicCodeLoadingException(
                    $"The state backend '{backendName}' is not supported yet. Please set the option"
                        + $" '{StateBackendOptions.StateBackend.Key}' to '{HashMapStateBackendName}'.",
                    null);

            default:
                logger?.LogInformation("Loading state backend via factory {Factory}", backendName);
                return CheckpointStorageLoader.LoadFactory<IStateBackendFactory<IStateBackend>>(
                    backendName, StateBackendOptions.StateBackend, "state backend").CreateFromConfig(config);
        }
    }

    /// <summary>Checks if an application-defined state backend is given, and if not, loads the state backend
    /// from the configuration, from the parameter '<see cref="StateBackendOptions.StateBackend"/>'.</summary>
    /// <remarks>If an application-defined state backend is found, and the state backend is a
    /// <see cref="IConfigurableStateBackend"/>, this methods calls
    /// <see cref="IConfigurableStateBackend.Configure"/> on the state backend.</remarks>
    /// <param name="fromApplication">The state backend defined by the application, or null.</param>
    /// <param name="jobConfig">The job level configuration to load the state backend from</param>
    /// <param name="clusterConfig">The cluster level configuration to load the state backend from</param>
    /// <param name="logger">Optionally, a logger to log actions to (may be null)</param>
    /// <returns>The instantiated state backend.</returns>
    /// <exception cref="DynamicCodeLoadingException">Thrown if a state backend factory is configured and the
    /// factory class was not found or the factory could not be instantiated</exception>
    /// <exception cref="IllegalConfigurationException">May be thrown by the StateBackendFactory when creating
    /// / configuring the state backend in the factory</exception>
    /// <exception cref="IOException">May be thrown by the StateBackendFactory when instantiating the state
    /// backend</exception>
    public static IStateBackend FromApplicationOrConfigOrDefault(
        IStateBackend? fromApplication, Configuration jobConfig, Configuration clusterConfig, ILogger? logger)
    {
        ArgumentNullException.ThrowIfNull(jobConfig);
        ArgumentNullException.ThrowIfNull(clusterConfig);

        // Job level config can override the cluster level config.
        var mergedConfig = new Configuration(clusterConfig);
        mergedConfig.AddAll(jobConfig);
        if (mergedConfig.Get(StateChangelogOptions.EnableStateChangeLog))
        {
            throw new DynamicCodeLoadingException(
                "The changelog of state is not supported yet. Please disable the option"
                    + $" '{StateChangelogOptions.EnableStateChangeLog.Key}'.",
                null);
        }

        IStateBackend backend = LoadFromApplicationOrConfigOrDefault(
            fromApplication, mergedConfig, clusterConfig, logger);
        Log.LogInformation(
            "State backend loader loads the state backend as {StateBackend}", backend.GetType().Name);
        return backend;
    }

    private static IStateBackend LoadFromApplicationOrConfigOrDefault(
        IStateBackend? fromApplication,
        Configuration mergedConfig,
        Configuration clusterConfig,
        ILogger? logger)
    {
        if (fromApplication is null)
        {
            // (2) check if the config defines a state backend
            return LoadStateBackendFromConfig(mergedConfig, logger);
        }

        // (1) the application defined state backend has precedence
        IStateBackend backend = fromApplication;
        // see if this is supposed to pick up additional configuration parameters
        if (fromApplication is IConfigurableStateBackend configurableStateBackend)
        {
            // needs to pick up configuration
            logger?.LogInformation(
                "Using job/cluster config to configure application-defined state backend: {StateBackend}",
                fromApplication);
            // Use cluster config for backwards compatibility.
            backend = configurableStateBackend.Configure(clusterConfig);
        }
        logger?.LogInformation("Using application-defined state backend: {StateBackend}", backend);
        return backend;
    }

    /// <summary>Checks whether state backend uses managed memory, without having to deserialize or load the
    /// state backend.</summary>
    /// <param name="config">Cluster configuration.</param>
    /// <param name="stateBackendFromApplicationUsesManagedMemory">Whether the application-defined backend
    /// uses Flink's managed memory. Null if application has not defined a backend.</param>
    /// <returns>Whether the state backend uses managed memory.</returns>
    public static bool StateBackendFromApplicationOrConfigOrDefaultUseManagedMemory(
        Configuration config, bool? stateBackendFromApplicationUsesManagedMemory)
    {
        ArgumentNullException.ThrowIfNull(config);

        // (1) the application defined state backend has precedence
        if (stateBackendFromApplicationUsesManagedMemory is { } usesManagedMemory)
        {
            return usesManagedMemory;
        }

        // (2) check if the config defines a state backend
        try
        {
            return LoadStateBackendFromConfig(config, Log).UseManagedMemory;
        }
        catch (Exception e)
            when (e is IllegalConfigurationException or DynamicCodeLoadingException or IOException)
        {
            Log.LogWarning(
                e,
                "Cannot decide whether state backend uses managed memory. Will reserve managed memory by "
                    + "default.");
            return true;
        }
    }
}
