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

namespace FlinkNet.Api.Common;

/// <summary>Possible states of an application.</summary>
[PublicEvolving]
public enum ApplicationState
{
    /// <summary>The application is newly created and has not started running.</summary>
    Created,

    /// <summary>The application has started running.</summary>
    Running,

    /// <summary>The application has encountered a failure and is waiting for the cleanup to
    /// complete.</summary>
    Failing,

    /// <summary>The application has failed due to an exception.</summary>
    Failed,

    /// <summary>The application is being canceled.</summary>
    Canceling,

    /// <summary>The application has been canceled.</summary>
    Canceled,

    /// <summary>All jobs in the application have completed, See
    /// <see cref="DeploymentOptions.TerminateApplicationOnAnyJobException"/> for more information.</summary>
    Finished,
}

/// <summary>Operations on <see cref="ApplicationState"/>, ported from the Java enum's members.</summary>
[PublicEvolving]
public static class ApplicationStates
{
    public static bool IsTerminalState(this ApplicationState state) =>
        state is ApplicationState.Failed or ApplicationState.Canceled or ApplicationState.Finished;

    /// <summary>
    /// Derives the ApplicationState that corresponds to the given JobStatus. This method only accepts
    /// globally terminal JobStatus. If the job status is not globally terminal, this method throws an
    /// ArgumentException.
    /// </summary>
    public static ApplicationState FromJobStatus(JobStatus jobStatus) =>
        jobStatus switch
        {
            JobStatus.Failed => ApplicationState.Failed,
            JobStatus.Canceled => ApplicationState.Canceled,
            JobStatus.Finished => ApplicationState.Finished,
            _ => throw new ArgumentException(
                "JobStatus " + jobStatus + " does not have a corresponding ApplicationState."),
        };
}
