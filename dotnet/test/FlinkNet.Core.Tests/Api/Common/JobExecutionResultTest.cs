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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Core.Execution;
using FlinkNet.Util;
using Xunit;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Tests.Api.Common;

public class JobExecutionResultTest
{
    private static readonly JobID JobId = JobID.FromHexString("fd72014d4c864993a2e5a9287b4a9c5d");

    [Fact]
    public void TestSubmissionResult()
    {
        var result = new JobSubmissionResult(JobId);

        Assert.Same(JobId, result.JobID);
        Assert.False(result.IsJobExecutionResult);
        var e = Assert.Throws<InvalidCastException>(result.GetJobExecutionResult);
        Assert.Equal("This JobSubmissionResult is not a JobExecutionResult.", e.Message);
        Assert.Throws<ArgumentNullException>(() => new JobSubmissionResult(null!));
    }

    [Fact]
    public void TestExecutionResult()
    {
        JobExecutionResult result = Result(("orders", 5L), ("name", "Flink"));

        Assert.Same(JobId, result.JobID);
        Assert.True(result.IsJobExecutionResult);
        Assert.Same(result, result.GetJobExecutionResult());
        Assert.Equal(TimeSpan.FromMilliseconds(1500), result.NetRuntime);
        Assert.Equal(5L, result.GetAccumulatorResult<long>("orders"));
        Assert.Equal(5L, result.GetAccumulatorResult<long?>("orders"));
        Assert.Equal(5L, result.GetAccumulatorResult<object>("orders"));
        Assert.Equal("Flink", result.GetAccumulatorResult<string>("name"));
        Assert.Equal(
            new Dictionary<string, object?> { ["orders"] = 5L, ["name"] = "Flink" },
            result.GetAllAccumulatorResults());
    }

    /// <summary>A missing accumulator is null, which some types cannot represent.</summary>
    [Fact]
    public void TestMissingAccumulator()
    {
        JobExecutionResult result = Result(("orders", 5L));

        Assert.Null(result.GetAccumulatorResult<long?>("order"));
        Assert.Null(result.GetAccumulatorResult<string>("order"));
        Assert.Null(result.GetAccumulatorResult<object>("order"));
        var e = Assert.Throws<InvalidCastException>(() => result.GetAccumulatorResult<long>("order"));
        Assert.Equal(
            "There is no accumulator 'order', which the non-nullable value type System.Int64 cannot "
                + "represent; use a nullable value type instead.",
            e.Message);
    }

    /// <summary>The result of an accumulator can also be null.</summary>
    [Fact]
    public void TestNullResult()
    {
        JobExecutionResult result = Result(("last", null));

        Assert.Null(result.GetAccumulatorResult<long?>("last"));
        Assert.Null(result.GetAccumulatorResult<string>("last"));
        var e = Assert.Throws<InvalidCastException>(() => result.GetAccumulatorResult<long>("last"));
        Assert.StartsWith("The result of the accumulator 'last' is null", e.Message);
        Assert.Equal(new Dictionary<string, object?> { ["last"] = null }, result.GetAllAccumulatorResults());
        Assert.Contains("- last: null", result.ToString());
    }

    [Fact]
    public void TestResultOfOtherType()
    {
        JobExecutionResult result = Result(("orders", 5L));

        var e = Assert.Throws<InvalidCastException>(() => result.GetAccumulatorResult<int>("orders"));
        Assert.Equal(
            "The result of the accumulator 'orders' is of type System.Int64, not System.Int32.", e.Message);
        Assert.Throws<InvalidCastException>(() => result.GetAccumulatorResult<int?>("orders"));
        Assert.Throws<InvalidCastException>(() => result.GetAccumulatorResult<string>("orders"));
    }

    /// <summary>The failure of an accumulator is only thrown if someone asks for its result.</summary>
    [Fact]
    public void TestFailedAccumulator()
    {
        var failure = new IOException("broken");
        var result = new JobExecutionResult(
            JobId,
            TimeSpan.Zero,
            new Dictionary<string, OptionalFailure<object?>>
            {
                ["good"] = OptionalFailure<object?>.Of(1),
                ["bad"] = OptionalFailure<object?>.OfFailure(failure),
            });

        Assert.Equal(1, result.GetAccumulatorResult<int>("good"));
        var e = Assert.Throws<FlinkRuntimeException>(() => result.GetAccumulatorResult<int?>("bad"));
        Assert.Same(failure, e.InnerException);
        Assert.Throws<FlinkRuntimeException>(result.GetAllAccumulatorResults);
    }

    [Fact]
    public void TestToString()
    {
        Assert.Equal(
            "Program execution finished\nJob with JobID fd72014d4c864993a2e5a9287b4a9c5d has finished.\n"
                + "Job Runtime: 1500 ms\nAccumulator Results: \n- orders (System.Int64): 5"
                + Environment.NewLine + "\n",
            Result(("orders", 5L)).ToString());

        // without accumulators
        Assert.Equal(
            "Program execution finished\nJob with JobID fd72014d4c864993a2e5a9287b4a9c5d has finished.\n"
                + "Job Runtime: 1 ms\n",
            new JobExecutionResult(JobId, TimeSpan.FromMilliseconds(1.9), null).ToString());
    }

    /// <summary>The accumulators of a job give a result.</summary>
    [Fact]
    public void TestResultOfAccumulators()
    {
        var counter = new LongCounter();
        counter.Add(3);
        var list = new ListAccumulator<string>();
        list.Add("a");
        var result = new JobExecutionResult(
            JobId,
            TimeSpan.Zero,
            AccumulatorHelper.ToResultMap(
                new Dictionary<string, IAccumulator> { ["counter"] = counter, ["list"] = list }));

        Assert.Equal(3, result.GetAccumulatorResult<long>("counter"));
        Assert.Equal(["a"], result.GetAccumulatorResult<IList<string>>("list")!);
    }

    [Fact]
    public void TestDetachedResult()
    {
        JobExecutionResult result = new DetachedJobExecutionResult(JobId);

        Assert.Same(JobId, result.JobID);
        Assert.False(result.IsJobExecutionResult);
        Assert.Same(result, result.GetJobExecutionResult());
        Assert.Equal("Job has been submitted with JobID " + JobId, result.ToString());

        const string message = "Job was submitted in detached mode. Results of job execution, such as "
            + "accumulators, runtime, etc. are not available. ";
        Assert.Equal(message, Assert.Throws<InvalidProgramException>(() => result.NetRuntime).Message);
        Assert.Equal(
            message, Assert.Throws<InvalidProgramException>(result.GetAllAccumulatorResults).Message);
        Assert.Equal(
            message + "Please make sure your program doesn't call an eager execution function "
                + "[collect, print, printToErr, count]. ",
            Assert.Throws<InvalidProgramException>(() => result.GetAccumulatorResult<long>("n")).Message);
    }

    private static JobExecutionResult Result(params (string Name, object? Value)[] accumulators) =>
        new(
            JobId,
            TimeSpan.FromMilliseconds(1500),
            accumulators.ToDictionary(a => a.Name, a => OptionalFailure<object?>.Of(a.Value)));
}
