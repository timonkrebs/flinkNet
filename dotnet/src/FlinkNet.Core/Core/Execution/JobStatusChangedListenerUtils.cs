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
using FlinkNet.Util;

namespace FlinkNet.Core.Execution;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Util class for <see cref="IJobStatusChangedListener"/>.</summary>
[Internal]
public static class JobStatusChangedListenerUtils
{
    /// <summary>Create job status changed listeners from configuration for job.</summary>
    /// <param name="configuration">The job configuration.</param>
    /// <param name="ioExecutor">The executor that the listeners can use for IO-heavy operations.</param>
    /// <returns>the job status changed listeners.</returns>
    /// <exception cref="FlinkException">if the class of a listener's factory could not be found</exception>
    public static IList<IJobStatusChangedListener> CreateJobStatusChangedListeners(
        Configuration configuration, TaskScheduler ioExecutor)
    {
        IList<string>? factories = configuration.Get(DeploymentOptions.JobStatusChangedListeners);
        if (factories is null)
        {
            return [];
        }

        var context = new Context(configuration, ioExecutor);
        return factories
            .Select(InstantiationUtil.Instantiate<IJobStatusChangedListenerFactory>)
            .Select(factory => factory.CreateListener(context))
            .ToList();
    }

    private sealed class Context(Configuration configuration, TaskScheduler ioExecutor)
        : IJobStatusChangedListenerFactory.IContext
    {
        public Configuration GetConfiguration() => configuration;

        public TaskScheduler GetIOExecutor() => ioExecutor;
    }
}
