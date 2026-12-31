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

namespace FlinkNet.Runtime.Metrics.Dump;

/// <summary>Container for scope related information as required by the MetricQueryService.</summary>
/// <param name="Scope">The remaining scope (not covered by specific fields).</param>
public abstract record QueryScopeInfo(string Scope)
{
    /// <summary>Categories to be returned by <see cref="Category"/> to avoid type checks.</summary>
    public const byte InfoCategoryJobManager = 0;

    public const byte InfoCategoryTaskManager = 1;

    public const byte InfoCategoryJob = 2;

    public const byte InfoCategoryTask = 3;

    public const byte InfoCategoryOperator = 4;

    public const byte InfoCategoryJobManagerOperator = 5;

    /// <summary>Returns the category for this QueryScopeInfo.</summary>
    public abstract byte Category { get; }

    /// <summary>Create a copy of this QueryScopeInfo and append the given scope.</summary>
    /// <param name="additionalScope">scope to append</param>
    /// <returns>modified copy of this QueryScopeInfo</returns>
    public QueryScopeInfo Copy(string additionalScope) =>
        this with { Scope = Scope.Length == 0 ? additionalScope : Scope + "." + additionalScope };

    public sealed override string ToString() => $"QueryScopeInfo{{scope='{Scope}', category='{Category}'}}";

    /// <summary>Container for the task manager scope. Stores the ID of the TaskManager.</summary>
    public sealed record TaskManagerQueryScopeInfo(string TaskManagerID, string Scope = "")
        : QueryScopeInfo(Scope)
    {
        public override byte Category => InfoCategoryTaskManager;
    }

    /// <summary>Container for the job scope. Stores the ID of the job.</summary>
    public sealed record JobQueryScopeInfo(string JobID, string Scope = "") : QueryScopeInfo(Scope)
    {
        public override byte Category => InfoCategoryJob;
    }

    /// <summary>Container for the task scope. Stores the ID of the job/vertex and subtask index.</summary>
    public sealed record TaskQueryScopeInfo(
        string JobID, string VertexID, int SubtaskIndex, int AttemptNumber, string Scope = "")
        : QueryScopeInfo(Scope)
    {
        public override byte Category => InfoCategoryTask;
    }

    /// <summary>Container for the operator scope. Stores the ID of the job/vertex, the subtask index and the
    /// name of the operator.</summary>
    public sealed record OperatorQueryScopeInfo(
        string JobID,
        string VertexID,
        int SubtaskIndex,
        int AttemptNumber,
        string OperatorName,
        string Scope = "")
        : QueryScopeInfo(Scope)
    {
        public override byte Category => InfoCategoryOperator;
    }
}
