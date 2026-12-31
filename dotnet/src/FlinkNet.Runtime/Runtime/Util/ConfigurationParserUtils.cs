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
using FlinkNet.Util;

namespace FlinkNet.Runtime.Util;

/// <summary>Utility class to extract related parameters from configuration and to sanity check
/// them.</summary>
public static class ConfigurationParserUtils
{
    /// <summary>The minimal size of a memory segment. Java defines it in the <c>MemoryManager</c>.</summary>
    private const int MinPageSize = 4 * 1024;

    /// <summary>Validates a condition for a config parameter and displays a standard exception, if the
    /// condition does not hold.</summary>
    /// <param name="condition">The condition that must hold. If the condition is false, an exception is
    /// thrown.</param>
    /// <param name="parameter">The parameter value. Will be shown in the exception message.</param>
    /// <param name="name">The name of the config parameter. Will be shown in the exception message.</param>
    /// <param name="errorMessage">The custom error message to append to the exception message.</param>
    /// <exception cref="IllegalConfigurationException">if the condition does not hold</exception>
    public static void CheckConfigParameter(
        bool condition, object? parameter, string name, string errorMessage)
    {
        if (!condition)
        {
            throw new IllegalConfigurationException(string.Create(
                CultureInfo.InvariantCulture,
                $"Invalid configuration value for {name} : {parameter} - {errorMessage}"));
        }
    }

    /// <summary>Parses the configuration to get the page size and validates the value.</summary>
    /// <returns>size of memory segment</returns>
    public static int GetPageSize(IReadableConfig configuration)
    {
        int pageSize =
            MathUtils.CheckedDownCast(configuration.Get(TaskManagerOptions.MemorySegmentSize)!.Bytes);

        // check page size of for minimum size
        CheckConfigParameter(
            pageSize >= MinPageSize,
            pageSize,
            TaskManagerOptions.MemorySegmentSize.Key,
            string.Create(CultureInfo.InvariantCulture, $"Minimum memory segment size is {MinPageSize}"));
        // check page size for power of two
        CheckConfigParameter(
            MathUtils.IsPowerOf2(pageSize),
            pageSize,
            TaskManagerOptions.MemorySegmentSize.Key,
            "Memory segment size must be a power of 2.");
        return pageSize;
    }
}
