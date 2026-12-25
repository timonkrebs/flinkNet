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

using System.Collections.ObjectModel;
using System.Globalization;
using System.Text;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Util;

namespace FlinkNet.Api.Common;

/// <summary>
/// The result of a job execution. Gives access to the execution time of the job, and to all accumulators
/// created by this job.
/// </summary>
[Public]
public class JobExecutionResult : JobSubmissionResult
{
    private readonly TimeSpan _netRuntime;

    private readonly IDictionary<string, OptionalFailure<object?>> _accumulatorResults;

    /// <summary>Creates a new JobExecutionResult.</summary>
    /// <param name="jobID">The job's ID.</param>
    /// <param name="netRuntime">The net runtime of the job (excluding pre-flight phase like the
    /// optimizer)</param>
    /// <param name="accumulators">A map of all accumulators produced by the job.</param>
    public JobExecutionResult(
        JobID jobID, TimeSpan netRuntime, IDictionary<string, OptionalFailure<object?>>? accumulators)
        : base(jobID)
    {
        _netRuntime = netRuntime;
        _accumulatorResults = accumulators ?? ReadOnlyDictionary<string, OptionalFailure<object?>>.Empty;
    }

    /// <inheritdoc/>
    public override bool IsJobExecutionResult => true;

    /// <inheritdoc/>
    public override JobExecutionResult GetJobExecutionResult() => this;

    /// <summary>
    /// The net execution time of the job, i.e., the execution time in the parallel system, without the
    /// pre-flight steps like the optimizer.
    ///
    /// <para>PORT NOTE: Java returns the number of milliseconds, or the time in a given unit.</para>
    /// </summary>
    public virtual TimeSpan NetRuntime => _netRuntime;

    /// <summary>
    /// Gets the accumulator with the given name. Returns <c>null</c>, if no accumulator with that name was
    /// produced.
    ///
    /// <para>PORT NOTE: a type such as <c>long</c> has no null in .NET. For such a type, there is an
    /// exception instead; <c>long?</c> returns null as in Java.</para>
    /// </summary>
    /// <param name="accumulatorName">The name of the accumulator.</param>
    /// <typeparam name="T">The generic type of the accumulator value.</typeparam>
    /// <returns>The value of the accumulator with the given name.</returns>
    /// <exception cref="InvalidCastException">Thrown if the value has another type, or if there is no value
    /// and <typeparamref name="T"/> has no null.</exception>
    /// <exception cref="FlinkRuntimeException">Thrown if the accumulator has failed.</exception>
    public virtual T? GetAccumulatorResult<T>(string accumulatorName)
    {
        bool exists = _accumulatorResults.TryGetValue(accumulatorName, out OptionalFailure<object?>? result);
        object? value = result?.GetUnchecked();
        return value switch
        {
            T typed => typed,
            null when default(T) is null => default,
            null => throw new InvalidCastException(
                (exists
                    ? $"The result of the accumulator '{accumulatorName}' is null"
                    : $"There is no accumulator '{accumulatorName}'")
                    + $", which the non-nullable value type {typeof(T)} cannot represent; "
                    + "use a nullable value type instead."),
            _ => throw new InvalidCastException(
                $"The result of the accumulator '{accumulatorName}' is of type {value.GetType()}, "
                    + $"not {typeof(T)}."),
        };
    }

    /// <summary>
    /// Gets all accumulators produced by the job. The map contains the accumulators as mappings from the
    /// accumulator name to the accumulator value.
    /// </summary>
    /// <returns>A map containing all accumulators produced by the job.</returns>
    /// <exception cref="FlinkRuntimeException">Thrown if an accumulator has failed.</exception>
    public virtual IDictionary<string, object?> GetAllAccumulatorResults() =>
        _accumulatorResults.ToDictionary(entry => entry.Key, entry => entry.Value.GetUnchecked());

    public override string ToString()
    {
        var result = new StringBuilder();
        result.Append("Program execution finished").Append('\n');
        result.Append("Job with JobID ").Append(JobID).Append(" has finished.").Append('\n');
        result.Append(
            CultureInfo.InvariantCulture, $"Job Runtime: {TimeUtils.ToMillis(NetRuntime)} ms").Append('\n');

        IDictionary<string, object?> accumulatorsResult = GetAllAccumulatorResults();
        if (accumulatorsResult.Count > 0)
        {
            result.Append("Accumulator Results: ").Append('\n');
            result.Append(AccumulatorHelper.GetResultsFormatted(accumulatorsResult)).Append('\n');
        }
        return result.ToString();
    }
}
