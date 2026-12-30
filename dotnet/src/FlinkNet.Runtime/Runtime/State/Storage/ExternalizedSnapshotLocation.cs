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
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Storage;

/// <summary>The directories of checkpoints and savepoints, which are only set if they are
/// configured.</summary>
internal sealed record ExternalizedSnapshotLocation
{
    /// <param name="baseCheckpointPath">The directory of checkpoints, or null to use the configured
    /// one.</param>
    /// <param name="baseSavepointPath">The directory of savepoints, or null to use the configured
    /// one.</param>
    /// <param name="config">The configuration.</param>
    /// <exception cref="ArgumentException">If a directory is not valid.</exception>
    internal ExternalizedSnapshotLocation(
        Path? baseCheckpointPath, Path? baseSavepointPath = null, IReadableConfig? config = null)
    {
        BaseCheckpointPath = ValidatePath(
            ParameterOrConfigured(baseCheckpointPath, config, CheckpointingOptions.CheckpointsDirectory));
        BaseSavepointPath = ValidatePath(
            ParameterOrConfigured(baseSavepointPath, config, CheckpointingOptions.SavepointDirectory));
    }

    internal Path? BaseCheckpointPath { get; }

    internal Path? BaseSavepointPath { get; }

    /// <summary>Checks the validity of the path's scheme and path.</summary>
    private static Path? ValidatePath(Path? path)
    {
        if (path is null)
        {
            return null;
        }
        if (path.ToUri().Scheme is null)
        {
            throw new ArgumentException(
                "The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme "
                    + "explicitly in the URI.");
        }
        if (path.GetParent() is null)
        {
            throw new ArgumentException("Cannot use the root directory for checkpoints.");
        }
        return path;
    }

    private static Path? ParameterOrConfigured(
        Path? path, IReadableConfig? config, ConfigOption<string> option)
    {
        if (path is not null || config is null || !config.TryGet(option, out string? configValue))
        {
            return path;
        }
        try
        {
            return new Path(configValue);
        }
        catch (ArgumentException e)
        {
            throw new IllegalConfigurationException(
                $"Cannot parse value for {option.Key} : {configValue} . Not a valid path.", e);
        }
    }
}
