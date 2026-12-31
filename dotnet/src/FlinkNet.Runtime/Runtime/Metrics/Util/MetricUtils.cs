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

using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Metrics.Util;

/// <summary>
/// Utility class to register pre-defined metric sets.
///
/// <para>PORT NOTE: only the part that metric groups need is ported so far.</para>
/// </summary>
public static class MetricUtils
{
    /// <summary>The maximum length of the name of an operator in metrics.</summary>
    private const int OperatorNameMaxLength = 80;

    /// <summary>The end of the name of an operator that belongs to a sink. If a name is too long, it
    /// remains.</summary>
    private static readonly string[] SinkSuffixes = [": Writer", ": Committer"];

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(MetricUtils));

    public static string? TruncateOperatorName(string? operatorName)
    {
        if (operatorName == null || operatorName.Length <= OperatorNameMaxLength)
        {
            return operatorName;
        }

        Log.LogWarning(
            "The operator name {OperatorName} exceeded the {MaxLength} characters length limit and was"
                + " truncated.",
            operatorName,
            OperatorNameMaxLength);
        string suffix =
            Array.Find(SinkSuffixes, suffix => operatorName.EndsWith(suffix, StringComparison.Ordinal)) ?? "";
        return operatorName[..(OperatorNameMaxLength - suffix.Length)] + suffix;
    }
}
