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

using System.Text;
using FlinkNet.Metrics;

namespace FlinkNet.Runtime.Metrics.Scope;

/// <summary>
/// This class represents the format after which the "scope" (or namespace) of the various component metric
/// groups is built. Component metric groups are for example "TaskManager", "Task", or "Operator".
///
/// <para>User defined scope formats allow users to include or exclude certain identifiers from the scope. The
/// scope for metrics belonging to the "Task" group could for example include the task attempt number (more
/// fine grained identification), or exclude it (continuity of the namespace across failure and
/// recovery).</para>
/// </summary>
public abstract class ScopeFormat
{
    // ------------------------------------------------------------------------
    //  Scope Format Special Characters
    // ------------------------------------------------------------------------

    /// <summary>
    /// If the scope format starts with this character, then the parent components scope format will be used
    /// as a prefix.
    ///
    /// <para>For example, if the TaskManager's job format is <c>"*.&lt;job_name&gt;"</c>, and the
    /// TaskManager format is <c>"&lt;host&gt;"</c>, then the job's metrics will have
    /// <c>"&lt;host&gt;.&lt;job_name&gt;"</c> as their scope.</para>
    /// </summary>
    public const string ScopeInheritParent = "*";

    public const string ScopeSeparator = ".";

    // ------------------------------------------------------------------------
    //  Scope Variables
    // ------------------------------------------------------------------------

    public static readonly string ScopeHost = AsVariable("host");

    // ----- Task Manager ----

    public static readonly string ScopeTaskManagerId = AsVariable("tm_id");

    // ----- Job -----

    public static readonly string ScopeJobId = AsVariable("job_id");
    public static readonly string ScopeJobName = AsVariable("job_name");

    // ----- Task ----

    public static readonly string ScopeTaskVertexId = AsVariable("task_id");
    public static readonly string ScopeTaskName = AsVariable("task_name");
    public static readonly string ScopeTaskAttemptId = AsVariable("task_attempt_id");
    public static readonly string ScopeTaskAttemptNum = AsVariable("task_attempt_num");
    public static readonly string ScopeTaskSubtaskIndex = AsVariable("subtask_index");

    // ----- Operator ----

    public static readonly string ScopeOperatorId = AsVariable("operator_id");
    public static readonly string ScopeOperatorName = AsVariable("operator_name");

    /// <summary>The template of the scope, with the variables in place.</summary>
    private readonly string[] _template;

    /// <summary>The positions of the template that are variables.</summary>
    private readonly List<int> _templatePositions = [];

    /// <summary>For each of these positions, the index of its value.</summary>
    private readonly List<int> _valuePositions = [];

    // ------------------------------------------------------------------------

    protected ScopeFormat(string format, ScopeFormat? parent, string[] variables)
    {
        ArgumentNullException.ThrowIfNull(format);
        string[] rawComponents = Split(format);

        // compute the template array
        if (rawComponents.Length > 0 && rawComponents[0] == ScopeInheritParent)
        {
            if (parent == null)
            {
                throw new ArgumentException(
                    "Component scope format requires parent prefix (starts with '" + ScopeInheritParent
                        + "'), but this component has no parent (is root component).");
            }
            Format = format.Length > 2 ? format[2..] : "<empty>";
            _template = [.. parent._template, .. rawComponents.AsSpan(1)];
        }
        else
        {
            Format = format.Length == 0 ? "<empty>" : format;
            _template = rawComponents;
        }

        // --- compute the replacement matching ---
        for (int i = 0; i < _template.Length; i++)
        {
            int valuePosition = Array.IndexOf(variables, _template[i]);
            if (valuePosition >= 0)
            {
                _templatePositions.Add(i);
                _valuePositions.Add(valuePosition);
            }
        }
    }

    // ------------------------------------------------------------------------

    /// <summary>The scope format without the reference to the format of the parent.</summary>
    public string Format { get; }

    /// <summary>Returns the components of the scope, with the values at the places of the variables that
    /// were passed to the constructor.</summary>
    protected string[] BindVariables(params string[] values)
    {
        string[] components = [.. _template];
        for (int i = 0; i < _templatePositions.Count; i++)
        {
            components[_templatePositions[i]] = values[_valuePositions[i]];
        }
        return components;
    }

    public override string ToString() => $"ScopeFormat '{Format}'";

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    /// <summary>Formats the given string to resemble a scope variable.</summary>
    /// <param name="scope">The string to format</param>
    /// <returns>The formatted string</returns>
    public static string AsVariable(string scope) => "<" + scope + ">";

    /// <summary>Joins the filtered components with the delimiter.</summary>
    public static string Concat(ICharacterFilter filter, char delimiter, params string[] components)
    {
        var sb = new StringBuilder(filter.FilterCharacters(components[0]));
        for (int x = 1; x < components.Length; x++)
        {
            sb.Append(delimiter).Append(filter.FilterCharacters(components[x]));
        }
        return sb.ToString();
    }

    protected static string ValueOrNull(object? value) =>
        value?.ToString() is { Length: > 0 } text ? text : "null";

    /// <summary>As in Java, empty components at the end are left out.</summary>
    private static string[] Split(string format)
    {
        if (format.Length == 0)
        {
            return [format];
        }
        string[] components = format.Split(ScopeSeparator);
        int length = components.Length;
        while (length > 0 && components[length - 1].Length == 0)
        {
            length--;
        }
        return components[..length];
    }
}
