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
using FlinkNet.Annotations.Docs;
using FlinkNet.Api.Common;

namespace FlinkNet.Configuration;

/// <summary>
/// The set of configuration options relating to TaskManager and Task settings.
///
/// <para>PORT NOTE: only the options of <see cref="ExecutionConfig"/>, of the network memory, of the
/// automatic size of its buffers and of the use of managed memory are ported so far; the others follow with
/// the code that reads them.</para>
/// </summary>
[PublicEvolving]
public static class TaskManagerOptions
{
    public const string ManagedMemoryConsumerNameOperator = "OPERATOR";
    public const string ManagedMemoryConsumerNameStateBackend = "STATE_BACKEND";
    public const string ManagedMemoryConsumerNamePython = "PYTHON";

    /// <summary>The local address of the network interface that the task manager binds to.</summary>
    [Documentation.Section(Documentation.Sections.CommonHostPort, Documentation.Sections.AllTaskManager)]
    public static readonly ConfigOption<string> BindHost =
        ConfigOptions.Key("taskmanager.bind-host")
            .StringType()
            .NoDefaultValue()
            .WithDescription(
                "The local address of the network interface that the task manager binds to. If not"
                    + " configured, '0.0.0.0' will be used.");

    /// <summary>Weights of managed memory consumers.</summary>
    [Documentation.Section(Documentation.Sections.CommonMemory)]
    public static readonly ConfigOption<IDictionary<string, string>> ManagedMemoryConsumerWeights =
        ConfigOptions.Key("taskmanager.memory.managed.consumer-weights")
            .MapType()
            .DefaultValue(
                new Dictionary<string, string>
                {
                    [ManagedMemoryConsumerNameOperator] = "70",
                    [ManagedMemoryConsumerNameStateBackend] = "70",
                    [ManagedMemoryConsumerNamePython] = "30",
                })
            .WithDescription(
                "Managed memory weights for different kinds of consumers. A slot’s"
                    + " managed memory is shared by all kinds of consumers it"
                    + " contains, proportionally to the kinds’ weights and"
                    + " regardless of the number of consumers from each kind."
                    + " Currently supported kinds of consumers are "
                    + ManagedMemoryConsumerNameOperator
                    + " (for built-in algorithms), "
                    + ManagedMemoryConsumerNameStateBackend
                    + " (for RocksDB state backend) and "
                    + ManagedMemoryConsumerNamePython
                    + " (for Python processes).");

    /// <summary>Time interval in milliseconds between two successive task cancellation attempts.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManager)]
    public static readonly ConfigOption<TimeSpan> TaskCancellationInterval =
        ConfigOptions.Key("task.cancellation.interval")
            .DurationType()
            .DefaultValue(TimeSpan.FromSeconds(30))
            .WithDeprecatedKeys("task.cancellation-interval")
            .WithDescription("Time interval between two successive task cancellation attempts.");

    /// <summary>
    /// Timeout in milliseconds after which a task cancellation times out and leads to a fatal
    /// TaskManager error. A value of <c>0</c> deactivates the watch dog. Notice that a task
    /// cancellation is different from both a task failure and a clean shutdown. Task cancellation
    /// timeout only applies to task cancellation and does not apply to task closing/clean-up caused
    /// by a task failure or a clean shutdown.
    /// </summary>
    [Documentation.Section(Documentation.Sections.AllTaskManager)]
    public static readonly ConfigOption<TimeSpan> TaskCancellationTimeout =
        ConfigOptions.Key("task.cancellation.timeout")
            .DurationType()
            .DefaultValue(TimeSpan.FromMinutes(3))
            .WithDescription(
                "Timeout after which a task cancellation times out and"
                    + " leads to a fatal TaskManager error. A value of 0 deactivates"
                    + " the watch dog. Notice that a task cancellation is different from"
                    + " both a task failure and a clean shutdown. "
                    + " Task cancellation timeout only applies to task cancellation and does not apply to"
                    + " task closing/clean-up caused by a task failure or a clean shutdown.");

    /// <summary>This configures how long we wait for the timers in milliseconds to finish all pending timer
    /// threads when the stream task is cancelled.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManager)]
    public static readonly ConfigOption<TimeSpan> TaskCancellationTimeoutTimers =
        ConfigOptions.Key("task.cancellation.timers.timeout")
            .DurationType()
            .DefaultValue(TimeSpan.FromMilliseconds(7500))
            .WithDeprecatedKeys("timerservice.exceptional.shutdown.timeout")
            .WithDescription(
                "Time we wait for the timers to finish all pending timer threads"
                    + " when the stream task is cancelled.");

    // ------------------------------------------------------------------------
    //  Memory of the network stack
    // ------------------------------------------------------------------------

    /// <summary>Size of memory buffers used by the network stack and the memory manager.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManager)]
    public static readonly ConfigOption<MemorySize> MemorySegmentSize =
        ConfigOptions.Key("taskmanager.memory.segment-size")
            .MemoryType()
            .DefaultValue(MemorySize.Parse("32kb"))
            .WithDescription("Size of memory buffers used by the network stack and the memory manager.");

    /// <summary>Minimum possible size of memory buffers used by the network stack and the memory
    /// manager.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManager)]
    public static readonly ConfigOption<MemorySize> MinMemorySegmentSize =
        ConfigOptions.Key("taskmanager.memory.min-segment-size")
            .MemoryType()
            .DefaultValue(MemorySize.Parse("256"))
            .WithDescription(
                "Minimum possible size of memory buffers used by the network stack and the memory manager. "
                    + "ex. can be used for automatic buffer size adjustment.");

    /// <summary>Starting size of memory buffers used by the network stack and the memory manager.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManager)]
    public static readonly ConfigOption<MemorySize> StartingMemorySegmentSize =
        ConfigOptions.Key("taskmanager.memory.starting-segment-size")
            .MemoryType()
            .DefaultValue(MemorySize.Parse("1024"))
            .WithDescription(
                "Starting size of memory buffers used by the network stack and the memory manager, "
                    + "when using automatic buffer size adjustment.");

    /// <summary>Min Network Memory size for TaskExecutors.</summary>
    [Documentation.Section(Documentation.Sections.CommonMemory)]
    public static readonly ConfigOption<MemorySize> NetworkMemoryMin =
        ConfigOptions.Key("taskmanager.memory.network.min")
            .MemoryType()
            .DefaultValue(MemorySize.Parse("64m"))
            .WithDeprecatedKeys("taskmanager.network.memory.min")
            .WithDescription(
                "Min Network Memory size for TaskExecutors. Network Memory is off-heap memory reserved for "
                    + "ShuffleEnvironment (e.g., network buffers). Network Memory size is derived to make up "
                    + "the configured fraction of the Total Flink Memory. If the derived size is "
                    + "less/greater than the configured min/max size, the min/max size will be used. The "
                    + "exact size of Network Memory can be explicitly specified by setting the min/max to "
                    + "the same value.");

    /// <summary>Max Network Memory size for TaskExecutors.</summary>
    [Documentation.Section(Documentation.Sections.CommonMemory)]
    [Documentation.OverrideDefault("infinite")]
    public static readonly ConfigOption<MemorySize> NetworkMemoryMax =
        ConfigOptions.Key("taskmanager.memory.network.max")
            .MemoryType()
            .DefaultValue(MemorySize.MaxValue)
            .WithDeprecatedKeys("taskmanager.network.memory.max")
            .WithDescription(
                "Max Network Memory size for TaskExecutors. Network Memory is off-heap memory reserved for "
                    + "ShuffleEnvironment (e.g., network buffers). Network Memory size is derived to make up "
                    + "the configured fraction of the Total Flink Memory. If the derived size is "
                    + "less/greater than the configured min/max size, the min/max size will be used. By "
                    + "default, the max limit of Network Memory is Long.MAX_VALUE. The exact size of Network "
                    + "Memory can be explicitly specified by setting the min/max to the same value.");

    /// <summary>Fraction of Total Flink Memory to be used as Network Memory.</summary>
    [Documentation.Section(Documentation.Sections.CommonMemory)]
    public static readonly ConfigOption<float> NetworkMemoryFraction =
        ConfigOptions.Key("taskmanager.memory.network.fraction")
            .FloatType()
            .DefaultValue(0.1f)
            .WithDeprecatedKeys("taskmanager.network.memory.fraction")
            .WithDescription(
                "Fraction of Total Flink Memory to be used as Network Memory. Network Memory is off-heap "
                    + "memory reserved for ShuffleEnvironment (e.g., network buffers). Network Memory size "
                    + "is derived to make up the configured fraction of the Total Flink Memory. If the "
                    + "derived size is less/greater than the configured min/max size, the min/max size will "
                    + "be used. The exact size of Network Memory can be explicitly specified by setting the "
                    + "min/max size to the same value.");

    // ------------------------------------------------------------------------
    //  Automatic size of the network buffers
    // ------------------------------------------------------------------------

    /// <summary>The period between recalculation the relevant size of the buffer.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManagerNetwork)]
    public static readonly ConfigOption<TimeSpan> BufferDebloatPeriod =
        ConfigOptions.Key("taskmanager.network.memory.buffer-debloat.period")
            .DurationType()
            .DefaultValue(TimeSpan.FromMilliseconds(200))
            .WithDescription(
                "The minimum period of time after which the buffer size will be debloated if required. The "
                    + "low value provides a fast reaction to the load fluctuation but can influence the "
                    + "performance.");

    /// <summary>The number of samples requires for the buffer size adjustment.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManagerNetwork)]
    public static readonly ConfigOption<int> BufferDebloatSamples =
        ConfigOptions.Key("taskmanager.network.memory.buffer-debloat.samples")
            .IntType()
            .DefaultValue(20)
            .WithDescription(
                "The number of the last buffer size values that will be taken for the correct calculation of "
                    + "the new one.");

    /// <summary>The total time for which automated adjusted buffers should be fully consumed.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManagerNetwork)]
    public static readonly ConfigOption<TimeSpan> BufferDebloatTarget =
        ConfigOptions.Key("taskmanager.network.memory.buffer-debloat.target")
            .DurationType()
            .DefaultValue(TimeSpan.FromSeconds(1))
            .WithDescription(
                "The target total time after which buffered in-flight data should be fully consumed. This "
                    + "configuration option will be used, in combination with the measured throughput, to "
                    + "adjust the amount of in-flight data.");

    [Documentation.Section(Documentation.Sections.AllTaskManagerNetwork)]
    public static readonly ConfigOption<bool> BufferDebloatEnabled =
        ConfigOptions.Key("taskmanager.network.memory.buffer-debloat.enabled")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "The switch of the automatic buffered debloating feature. If enabled the amount of in-flight "
                    + "data will be adjusted automatically accordingly to the measured throughput.");

    /// <summary>Difference between the new and the old buffer size for applying the new value(in
    /// percent).</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManagerNetwork)]
    public static readonly ConfigOption<int> BufferDebloatThresholdPercentages =
        ConfigOptions.Key("taskmanager.network.memory.buffer-debloat.threshold-percentages")
            .IntType()
            .DefaultValue(25)
            .WithDescription(
                "The minimum difference in percentage between the newly calculated buffer size and the old "
                    + "one to announce the new value. Can be used to avoid constant back and forth small "
                    + "adjustments.");
}
