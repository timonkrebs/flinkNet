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

namespace FlinkNet.Configuration;

/// <summary>
/// RPC configuration options.
///
/// <para>PORT NOTE: only the options for calls within a process are ported so far; the others follow with the
/// calls between machines. The keys still start with <c>pekko</c>, the library that Java uses for RPC, so
/// that configuration files stay valid.</para>
/// </summary>
[PublicEvolving]
public static class RpcOptions
{
    /// <summary>Flag whether to capture call stacks for RPC ask calls.</summary>
    public static readonly ConfigOption<bool> CaptureAskCallstack =
        ConfigOptions.Key("pekko.ask.callstack")
            .BooleanType()
            .DefaultValue(true)
            .WithDeprecatedKeys("akka.ask.callstack")
            .WithDescription(
                "If true, call stack for asynchronous asks are captured. That way, when an ask fails (for "
                    + "example times out), you get a proper exception, describing to the original method "
                    + "call and call site. Note that in case of having millions of concurrent RPC calls, "
                    + "this may add to the memory footprint.");

    /// <summary>Timeout for ask calls.</summary>
    public static readonly ConfigOption<TimeSpan> AskTimeoutDuration =
        ConfigOptions.Key("pekko.ask.timeout")
            .DurationType()
            .DefaultValue(TimeSpan.FromSeconds(10))
            .WithDeprecatedKeys("akka.ask.timeout")
            .WithDescription(
                "Timeout used for all futures and blocking Pekko calls. If Flink fails due to timeouts then "
                    + "you should try to increase this value. Timeouts can be caused by slow machines or a "
                    + "congested network. The timeout value requires a time-unit specifier (ms/s/min/h/d).");

    /// <summary>Maximum number of messages until another endpoint is executed by the same thread.</summary>
    public static readonly ConfigOption<int> DispatcherThroughput =
        ConfigOptions.Key("pekko.throughput")
            .IntType()
            .DefaultValue(15)
            .WithDeprecatedKeys("akka.throughput")
            .WithDescription(
                "Number of messages that are processed in a batch before returning the thread to the pool. "
                    + "Low values denote a fair scheduling whereas high values can increase the performance "
                    + "at the cost of unfairness.");

    public static readonly ConfigOption<double> ForkJoinExecutorParallelismFactor =
        ConfigOptions.Key("pekko.fork-join-executor.parallelism-factor")
            .DoubleType()
            .DefaultValue(2.0)
            .WithDeprecatedKeys("akka.fork-join-executor.parallelism-factor")
            .WithDescription(
                "The parallelism factor is used to determine thread pool size using the following formula: "
                    + "ceil(available processors * factor). Resulting size is then bounded by the "
                    + "parallelism-min and parallelism-max values.");

    public static readonly ConfigOption<int> ForkJoinExecutorParallelismMin =
        ConfigOptions.Key("pekko.fork-join-executor.parallelism-min")
            .IntType()
            .DefaultValue(8)
            .WithDeprecatedKeys("akka.fork-join-executor.parallelism-min")
            .WithDescription("Min number of threads to cap factor-based parallelism number to.");

    public static readonly ConfigOption<int> ForkJoinExecutorParallelismMax =
        ConfigOptions.Key("pekko.fork-join-executor.parallelism-max")
            .IntType()
            .DefaultValue(64)
            .WithDeprecatedKeys("akka.fork-join-executor.parallelism-max")
            .WithDescription("Max number of threads to cap factor-based parallelism number to.");
}
