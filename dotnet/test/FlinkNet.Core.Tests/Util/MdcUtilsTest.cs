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
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Util;

/// <summary>Tests for the <see cref="MdcUtils"/>.</summary>
public sealed class MdcUtilsTest : IDisposable
{
    private static readonly ILogger Logger = FlinkLogging.CreateLogger(typeof(MdcUtilsTest));

    private readonly LoggerAuditing _loggerAuditing = new(typeof(MdcUtilsTest), LogLevel.Debug);

    public void Dispose() => _loggerAuditing.Dispose();

    [Fact]
    public void TestJobIDAsContext()
    {
        var jobId = new JobID();

        Assert.Equal(
            new Dictionary<string, string> { ["flink-job-id"] = jobId.ToHexString() },
            MdcUtils.AsContextData(jobId));
    }

    [Fact]
    public void TestMdcCloseableAddsJobId()
    {
        var jobId = new JobID();

        using (MdcUtils.WithContext(MdcUtils.AsContextData(jobId)))
        {
            Logger.LogWarning("ignore");
        }

        AssertJobIdLogged(jobId);
    }

    [Fact]
    public void TestMdcCloseableRemovesJobId()
    {
        using (MdcUtils.WithContext(MdcUtils.AsContextData(new JobID())))
        {
            // ...
        }

        Logger.LogWarning("with-job");

        AssertJobIdLogged(null);
    }

    [Fact]
    public async Task TheContextAlsoAppliesAfterAnAwait()
    {
        var jobId = new JobID();

        using (MdcUtils.WithContext(MdcUtils.AsContextData(jobId)))
        {
            await Task.Yield();
            await Task.Run(() => Logger.LogInformation("ignore"));
        }

        AssertJobIdLogged(jobId);
    }

    [Fact]
    public void ContextsCanBeNested()
    {
        var jobId = new JobID();

        using (MdcUtils.WithContext(MdcUtils.AsContextData(jobId)))
        using (MdcUtils.WithContext(new Dictionary<string, string> { ["task"] = "map", ["attempt"] = "1" }))
        {
            Logger.LogInformation("ignore");
        }

        Assert.Equal(
            $"flink-job-id={jobId.ToHexString()}, task=map, attempt=1",
            Assert.Single(_loggerAuditing.Events).ContextData);
    }

    /// <summary>Loggers that write to a console use the text, and others the attributes.</summary>
    [Fact]
    public void AContextHasAttributesAndAText()
    {
        var context = new Dictionary<string, string> { ["task"] = "map", ["attempt"] = "1" };

        var scope = new MdcUtils.Scope(context);

        Assert.Equal([new("task", "map"), new("attempt", "1")], scope);
        Assert.Equal("task: map, attempt: 1", scope.ToString());
    }

    [Fact]
    public void AnEmptyContextAddsNothing() =>
        Assert.Null(MdcUtils.WithContext(new Dictionary<string, string>()));

    private void AssertJobIdLogged(JobID? jobId) =>
        Assert.Equal(
            jobId is null ? "" : $"flink-job-id={jobId.ToHexString()}",
            Assert.Single(_loggerAuditing.Events).ContextData);
}
