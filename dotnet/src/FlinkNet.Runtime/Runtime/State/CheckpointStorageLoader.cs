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

using FlinkNet.Annotations;
using FlinkNet.Configuration;
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>This class contains utility methods to load checkpoint storage from configurations.</summary>
[Internal]
public static class CheckpointStorageLoader
{
    private const string JobManagerStorageName = "jobmanager";

    private const string FileSystemStorageName = "filesystem";

    private const string LegacyPrecedenceLogMessage =
        "Legacy state backends can also be used as checkpoint storage and take precedence for "
            + "backward-compatibility reasons.";

    /// <summary>
    /// Loads the checkpoint storage from the configuration, from the parameter
    /// '<see cref="CheckpointingOptions.CheckpointStorage"/>'.
    ///
    /// <para>The implementation can be specified either via their shortcut name, or via the class name of a
    /// <see cref="ICheckpointStorageFactory{T}"/>, such as <c>Example.MyFactory, Example</c>. If a class name
    /// is specified, the factory is instantiated (via its zero-argument constructor) and its CreateFromConfig
    /// method is called.</para>
    /// </summary>
    /// <param name="config">The configuration to load the checkpoint storage from</param>
    /// <param name="logger">Optionally, a logger to log actions to (may be null)</param>
    /// <returns>The instantiated checkpoint storage, or null if none is configured.</returns>
    /// <exception cref="DynamicCodeLoadingException">Thrown if a checkpoint storage factory is configured and
    /// the factory class was not found or the factory could not be instantiated</exception>
    /// <exception cref="IllegalConfigurationException">May be thrown by the factory when creating /
    /// configuring the checkpoint storage in the factory</exception>
    public static ICheckpointStorage? FromConfig(IReadableConfig config, ILogger? logger)
    {
        ArgumentNullException.ThrowIfNull(config);

        ConfigOption<string> option = CheckpointingOptions.CheckpointStorage;
        if (config.Get(option) is not { } storageName)
        {
            logger?.LogDebug(
                "The configuration {Option} has not be set in the current sessions config.yaml. Falling back "
                    + "to a default CheckpointStorage type. Users are strongly encouraged explicitly set "
                    + "this configuration so they understand how their applications are checkpointing "
                    + "snapshots for fault-tolerance.",
                option.Key);
            return null;
        }

        switch (storageName.ToLowerInvariant())
        {
            case JobManagerStorageName:
                return CreateJobManagerCheckpointStorage(config, logger);

            case FileSystemStorageName:
                return CreateFileSystemCheckpointStorage(config, logger);

            default:
                logger?.LogInformation("Loading checkpoint storage via factory '{Factory}'", storageName);
                return LoadFactory<ICheckpointStorageFactory<ICheckpointStorage>>(
                    storageName, option, "checkpoint storage").CreateFromConfig(config);
        }
    }

    /// <summary>Creates the factory whose class name is configured.</summary>
    /// <param name="className">The name of the class with its assembly.</param>
    /// <param name="option">The option with the name.</param>
    /// <param name="description">What the factory creates, for the messages of exceptions.</param>
    /// <typeparam name="T">The type of the factory.</typeparam>
    internal static T LoadFactory<T>(string className, ConfigOption<string> option, string description)
    {
        try
        {
            return InstantiationUtil.Instantiate<T>(className);
        }
        catch (FlinkException e)
        {
            throw new DynamicCodeLoadingException(
                $"Cannot find configured {description} factory class: {className}", e);
        }
        catch (Exception e) when (e is InvalidCastException or InvalidOperationException)
        {
            throw new DynamicCodeLoadingException(
                $"The class configured under '{option.Key}' is not a valid {description} factory "
                    + $"({className})",
                e);
        }
    }

    /// <summary>
    /// Loads the configured <see cref="ICheckpointStorage"/> for the job based on the following precedent
    /// rules:
    ///
    /// <para>1) If the jobs configured <see cref="IStateBackend"/> implements
    /// <see cref="ICheckpointStorage"/> it will always be used. This is to maintain backwards compatibility
    /// with older versions of Flink that intermixed these responsibilities.</para>
    ///
    /// <para>2) The <see cref="ICheckpointStorage"/> instance passed by the application.</para>
    ///
    /// <para>3) The <see cref="ICheckpointStorage"/> specified via the configuration.</para>
    ///
    /// <para>4) If none of the above are specified, a default is used: the file system if a directory for
    /// checkpoints is configured, or the job manager.</para>
    /// </summary>
    /// <param name="fromApplication">The checkpoint storage instance passed to the jobs
    /// StreamExecutionEnvironment. Or null if not was set.</param>
    /// <param name="configuredStateBackend">The jobs configured state backend.</param>
    /// <param name="jobConfig">The job level configuration to load the checkpoint storage from.</param>
    /// <param name="clusterConfig">The cluster level configuration to load the checkpoint storage
    /// from.</param>
    /// <param name="logger">Optionally, a logger to log actions to (may be null).</param>
    /// <returns>The configured checkpoint storage instance.</returns>
    /// <exception cref="DynamicCodeLoadingException">Thrown if a checkpoint storage factory is configured and
    /// the factory class was not found or the factory could not be instantiated</exception>
    /// <exception cref="IllegalConfigurationException">May be thrown by the factory when creating /
    /// configuring the checkpoint storage in the factory</exception>
    public static ICheckpointStorage Load(
        ICheckpointStorage? fromApplication,
        IStateBackend configuredStateBackend,
        Configuration jobConfig,
        Configuration clusterConfig,
        ILogger? logger)
    {
        ArgumentNullException.ThrowIfNull(jobConfig);
        ArgumentNullException.ThrowIfNull(clusterConfig);
        ArgumentNullException.ThrowIfNull(configuredStateBackend);

        // Job level config can override the cluster level config.
        var mergedConfig = new Configuration(clusterConfig);
        mergedConfig.AddAll(jobConfig);
        bool isStorageConfigured = mergedConfig.Contains(CheckpointingOptions.CheckpointStorage);

        // Legacy state backends always take precedence for backwards compatibility.
        if (configuredStateBackend is ICheckpointStorage legacyStateBackend)
        {
            logger?.LogInformation(
                "Using legacy state backend {StateBackend} as Job checkpoint storage", legacyStateBackend);
            if (fromApplication is not null)
            {
                logger?.LogWarning(
                    "Checkpoint storage passed via StreamExecutionEnvironment is ignored because legacy "
                        + "state backend '{StateBackend}' is used. {Reason}",
                    legacyStateBackend.GetType(),
                    LegacyPrecedenceLogMessage);
            }
            if (isStorageConfigured)
            {
                logger?.LogWarning(
                    "Config option '{Option}' is ignored because legacy state backend '{StateBackend}' is "
                        + "used. {Reason}",
                    CheckpointingOptions.CheckpointStorage.Key,
                    legacyStateBackend.GetType(),
                    LegacyPrecedenceLogMessage);
            }
            return legacyStateBackend;
        }

        if (fromApplication is IConfigurableCheckpointStorage configurableCheckpointStorage)
        {
            logger?.LogInformation(
                "Using job/cluster config to configure application-defined checkpoint storage: {Storage}",
                fromApplication);
            if (isStorageConfigured)
            {
                logger?.LogWarning(
                    "Config option '{Option}' is ignored because the checkpoint storage passed via "
                        + "StreamExecutionEnvironment takes precedence.",
                    CheckpointingOptions.CheckpointStorage.Key);
            }
            // Use cluster config for backwards compatibility.
            return configurableCheckpointStorage.Configure(clusterConfig);
        }

        if (fromApplication is not null)
        {
            logger?.LogInformation(
                "Using application defined checkpoint storage: {Storage}", fromApplication);
            return fromApplication;
        }

        return FromConfig(mergedConfig, logger) ?? CreateDefaultCheckpointStorage(mergedConfig, logger);
    }

    /// <summary>Creates a default checkpoint storage instance if none was explicitly configured. For
    /// backwards compatibility, the default storage will be <see cref="FileSystemCheckpointStorage"/> if a
    /// checkpoint directory was configured, <see cref="JobManagerCheckpointStorage"/> otherwise.</summary>
    private static ICheckpointStorage CreateDefaultCheckpointStorage(
        IReadableConfig config, ILogger? logger) =>
        config.TryGet(CheckpointingOptions.CheckpointsDirectory, out _)
            ? CreateFileSystemCheckpointStorage(config, logger)
            : CreateJobManagerCheckpointStorage(config, logger);

    private static FileSystemCheckpointStorage CreateFileSystemCheckpointStorage(
        IReadableConfig config, ILogger? logger)
    {
        FileSystemCheckpointStorage storage = FileSystemCheckpointStorage.CreateFromConfig(config);
        logger?.LogInformation(
            "Checkpoint storage is set to '{Name}': (checkpoints \"{CheckpointPath}\")",
            FileSystemStorageName,
            storage.CheckpointPath);
        return storage;
    }

    private static JobManagerCheckpointStorage CreateJobManagerCheckpointStorage(
        IReadableConfig config, ILogger? logger)
    {
        logger?.LogInformation("Checkpoint storage is set to '{Name}'", JobManagerStorageName);
        return JobManagerCheckpointStorage.CreateFromConfig(config);
    }
}
