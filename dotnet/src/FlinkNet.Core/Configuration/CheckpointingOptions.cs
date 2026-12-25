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
using FlinkNet.Core.Execution;
using FlinkNet.Util;
using static FlinkNet.Configuration.Description.LinkElement;
using static FlinkNet.Configuration.Description.TextElement;
using DescriptionDoc = FlinkNet.Configuration.Description.Description;
using Retention = FlinkNet.Configuration.ExternalizedCheckpointRetention;

namespace FlinkNet.Configuration;

/// <summary>A collection of all configuration options that relate to checkpoints and savepoints.</summary>
[PublicEvolving]
public static class CheckpointingOptions
{
    // PORT NOTE: the descriptions have the spaces that are wrong in Java's.

    // ------------------------------------------------------------------------
    //  general checkpoint options
    // ------------------------------------------------------------------------

    /// <summary>
    /// The checkpoint storage used to checkpoint state for recovery.
    ///
    /// <para>The implementation can be specified either via their shortcut name, or via the class name of a
    /// <c>CheckpointStorageFactory</c>. If a CheckpointStorageFactory class name is specified, the factory is
    /// instantiated (via its zero-argument constructor) and its <c>CreateFromConfig</c> method is
    /// called.</para>
    ///
    /// <para>Recognized shortcut names are 'jobmanager' and 'filesystem'.</para>
    ///
    /// <para><see cref="CheckpointStorage"/> and <see cref="CheckpointsDirectory"/> are usually combined to
    /// configure the checkpoint location. By default, the checkpoint meta data and actual program state will
    /// be stored in the JobManager's memory directly.</para>
    ///
    /// <list type="bullet">
    ///   <item><description>When <see cref="CheckpointStorage"/> is set to 'jobmanager', if
    ///   <see cref="CheckpointsDirectory"/> is configured, the meta data of checkpoints will be persisted to
    ///   the path specified by <see cref="CheckpointsDirectory"/>. Otherwise, the meta data will be stored in
    ///   the JobManager's memory.</description></item>
    ///   <item><description>When <see cref="CheckpointStorage"/> is set to 'filesystem', a valid path must be
    ///   configured to <see cref="CheckpointsDirectory"/>, and the checkpoint meta data and actual program
    ///   state will both be persisted to the path.</description></item>
    /// </list>
    /// </summary>
    [Documentation.Section(Documentation.Sections.CommonCheckpointing, Position = 2)]
    public static readonly ConfigOption<string> CheckpointStorage =
        ConfigOptions.Key("execution.checkpointing.storage")
            .StringType()
            .NoDefaultValue()
            .WithDeprecatedKeys("state.checkpoint-storage")
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text("The checkpoint storage implementation to be used to checkpoint state.")
                    .LineBreak()
                    .Text(
                        "The implementation can be specified either via their shortcut name, or via the "
                            + "class name of a %s. If a factory is specified it is instantiated via its zero "
                            + "argument constructor and its %s method is called.",
                        Code("CheckpointStorageFactory"),
                        Code("CheckpointStorageFactory#createFromConfig(ReadableConfig, ClassLoader)"))
                    .LineBreak()
                    .Text("Recognized shortcut names are 'jobmanager' and 'filesystem'.")
                    .LineBreak()
                    .Text(
                        "'execution.checkpointing.storage' and 'execution.checkpointing.dir' are usually "
                            + "combined to configure the checkpoint location. By default, the checkpoint "
                            + "meta data and actual program state will be stored in the JobManager's memory "
                            + "directly. When 'execution.checkpointing.storage' is set to 'jobmanager', if "
                            + "'execution.checkpointing.dir' is configured, the meta data of checkpoints "
                            + "will be persisted to the path specified by 'execution.checkpointing.dir'. "
                            + "Otherwise, the meta data will be stored in the JobManager's memory. When "
                            + "'execution.checkpointing.storage' is set to 'filesystem', a valid path must "
                            + "be configured to 'execution.checkpointing.dir', and the checkpoint meta data "
                            + "and actual program state will both be persisted to the path.")
                    .Build());

    /// <summary>The maximum number of completed checkpoints to retain.</summary>
    [Documentation.Section(Documentation.Sections.CommonCheckpointing)]
    public static readonly ConfigOption<int> MaxRetainedCheckpoints =
        ConfigOptions.Key("execution.checkpointing.num-retained")
            .IntType()
            .DefaultValue(1)
            .WithDeprecatedKeys("state.checkpoints.num-retained")
            .WithDescription("The maximum number of completed checkpoints to retain.");

    /// <summary>
    /// Option whether to clean individual checkpoint's operatorstates in parallel. If enabled, operator
    /// states are discarded in parallel using the executor passed to the cleaner. This speeds up checkpoints
    /// cleaning, but adds load to the IO.
    /// </summary>
    [Documentation.Section(Documentation.Sections.CommonCheckpointing)]
    public static readonly ConfigOption<bool> CleanerParallelMode =
        ConfigOptions.Key("execution.checkpointing.cleaner.parallel-mode")
            .BooleanType()
            .DefaultValue(true)
            .WithDeprecatedKeys("state.checkpoint.cleaner.parallel-mode")
            .WithDescription(
                "Option whether to discard a checkpoint's states in parallel using the ExecutorService "
                    + "passed into the cleaner");

    /// <summary>
    /// Option whether to create incremental checkpoints, if possible. For an incremental checkpoint, only a
    /// diff from the previous checkpoint is stored, rather than the complete checkpoint state.
    ///
    /// <para>Once enabled, the state size shown in web UI or fetched from rest API only represents the delta
    /// checkpoint size instead of full checkpoint size.</para>
    ///
    /// <para>Some state backends may not support incremental checkpoints and ignore this option.</para>
    /// </summary>
    [Documentation.Section(Documentation.Sections.CommonCheckpointing)]
    public static readonly ConfigOption<bool> IncrementalCheckpoints =
        ConfigOptions.Key("execution.checkpointing.incremental")
            .BooleanType()
            .DefaultValue(false)
            .WithDeprecatedKeys("state.backend.incremental")
            .WithDescription(
                "Option whether to create incremental checkpoints, if possible. For an incremental "
                    + "checkpoint, only a diff from the previous checkpoint is stored, rather than the "
                    + "complete checkpoint state. Once enabled, the state size shown in web UI or fetched "
                    + "from rest API only represents the delta checkpoint size instead of full checkpoint "
                    + "size. Some state backends may not support incremental checkpoints and ignore this "
                    + "option.");

    /// <summary>
    /// The config parameter defining the root directories for storing file-based state for local recovery.
    ///
    /// <para>Local recovery currently only covers keyed state backends. Currently, MemoryStateBackend does
    /// not support local recovery and ignore this option.</para>
    /// </summary>
    [Documentation.Section(Documentation.Sections.CommonCheckpointing)]
    public static readonly ConfigOption<string> LocalRecoveryTaskManagerStateRootDirs =
        ConfigOptions.Key("execution.checkpointing.local-backup.dirs")
            .StringType()
            .NoDefaultValue()
            .WithDeprecatedKeys("taskmanager.state.local.root-dirs")
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "The config parameter defining the root directories for storing file-based state for "
                            + "local recovery. Local recovery currently only covers keyed state backends. If "
                            + "not configured it will default to <WORKING_DIR>/localState. The <WORKING_DIR> "
                            + "can be configured via %s",
                        Code("process.taskmanager.working-dir"))
                    .Build());

    // ------------------------------------------------------------------------
    //  Options specific to the file-system-based state backends
    // ------------------------------------------------------------------------

    /// <summary>
    /// The default directory for savepoints. Used by the state backends that write savepoints to file systems
    /// (HashMapStateBackend, EmbeddedRocksDBStateBackend).
    /// </summary>
    [Documentation.Section(Documentation.Sections.CommonCheckpointing, Position = 4)]
    public static readonly ConfigOption<string> SavepointDirectory =
        ConfigOptions.Key("execution.checkpointing.savepoint-dir")
            .StringType()
            .NoDefaultValue()
            .WithDeprecatedKeys("state.savepoints.dir", "savepoints.state.backend.fs.dir")
            .WithDescription(
                "The default directory for savepoints. Used by the state backends that write savepoints to "
                    + "file systems (HashMapStateBackend, EmbeddedRocksDBStateBackend).");

    /// <summary>
    /// The default directory used for storing the data files and meta data of checkpoints in a Flink
    /// supported filesystem. The storage path must be accessible from all participating processes/nodes (i.e.
    /// all TaskManagers and JobManagers). If <see cref="CheckpointStorage"/> is set to 'jobmanager', only the
    /// meta data of checkpoints will be stored in this directory.
    /// </summary>
    [Documentation.Section(Documentation.Sections.CommonCheckpointing, Position = 3)]
    public static readonly ConfigOption<string> CheckpointsDirectory =
        ConfigOptions.Key("execution.checkpointing.dir")
            .StringType()
            .NoDefaultValue()
            .WithDeprecatedKeys("state.checkpoints.dir", "state.backend.fs.checkpointdir")
            .WithDescription(
                "The default directory used for storing the data files and meta data of checkpoints in a "
                    + "Flink supported filesystem. The storage path must be accessible from all "
                    + "participating processes/nodes (i.e. all TaskManagers and JobManagers). If the '"
                    + CheckpointStorage.Key
                    + "' is set to 'jobmanager', only the meta data of checkpoints will be stored in this "
                    + "directory.");

    /// <summary>
    /// Whether to create sub-directories named by job id to store the data files and meta data of
    /// checkpoints. The default value is true to enable user could run several jobs with the same checkpoint
    /// directory at the same time. If this value is set to false, pay attention not to run several jobs with
    /// the same directory simultaneously.
    /// </summary>
    [Documentation.Section(Documentation.Sections.ExpertCheckpointing)]
    public static readonly ConfigOption<bool> CreateCheckpointSubDir =
        ConfigOptions.Key("execution.checkpointing.create-subdir")
            .BooleanType()
            .DefaultValue(true)
            .WithDeprecatedKeys("state.checkpoints.create-subdir")
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "Whether to create sub-directories named by job id under the '%s' to store the data "
                            + "files and meta data of checkpoints. The default value is true to enable user "
                            + "could run several jobs with the same checkpoint directory at the same time. "
                            + "If this value is set to false, pay attention not to run several jobs with the "
                            + "same directory simultaneously. ",
                        Code(CheckpointsDirectory.Key))
                    .LineBreak()
                    .Text(
                        "WARNING: This is an advanced configuration. If set to false, users must ensure that "
                            + "no multiple jobs are run with the same checkpoint directory, and that no "
                            + "files exist other than those necessary for the restoration of the current job "
                            + "when starting a new job.")
                    .Build());

    /// <summary>
    /// The minimum size of state data files. All state chunks smaller than that are stored inline in the root
    /// checkpoint metadata file.
    /// </summary>
    [Documentation.Section(Documentation.Sections.ExpertCheckpointing)]
    public static readonly ConfigOption<MemorySize> FsSmallFileThreshold =
        ConfigOptions.Key("execution.checkpointing.data-inline-threshold")
            .MemoryType()
            .DefaultValue(MemorySize.Parse("20kb"))
            .WithDescription(
                "The minimum size of state data files. All state chunks smaller than that are stored inline "
                    + "in the root checkpoint metadata file. The max memory threshold for this configuration "
                    + "is 1MB.")
            .WithDeprecatedKeys("state.storage.fs.memory-threshold", "state.backend.fs.memory-threshold");

    /// <summary>
    /// The default size of the write buffer for the checkpoint streams that write to file systems.
    /// </summary>
    [Documentation.Section(Documentation.Sections.ExpertCheckpointing)]
    public static readonly ConfigOption<int> FsWriteBufferSize =
        ConfigOptions.Key("execution.checkpointing.write-buffer-size")
            .IntType()
            .DefaultValue(4 * 1024)
            .WithDescription(
                "The default size of the write buffer for the checkpoint streams that write to file systems. "
                    + "The actual write buffer size is determined to be the maximum of the value of this "
                    + "option and option '" + FsSmallFileThreshold.Key + "'.")
            .WithDeprecatedKeys("state.storage.fs.write-buffer-size", "state.backend.fs.write-buffer-size");

    /// <summary>
    /// This option configures local backup for the state backend, which indicates whether to make backup
    /// checkpoint on local disk. If not configured, fallback to
    /// <see cref="StateRecoveryOptions.LocalRecovery"/>. By default, local backup is deactivated. Local
    /// backup currently only covers keyed state backends (including both the EmbeddedRocksDBStateBackend and
    /// the HashMapStateBackend).
    /// </summary>
    [Documentation.Section(Documentation.Sections.CommonCheckpointing)]
    public static readonly ConfigOption<bool> LocalBackupEnabled =
        ConfigOptions.Key("execution.checkpointing.local-backup.enabled")
            .BooleanType()
            .DefaultValue(StateRecoveryOptions.LocalRecovery.DefaultValue)
            .WithFallbackKeys(StateRecoveryOptions.LocalRecovery.Key)
            .WithDeprecatedKeys("state.backend.local-recovery")
            .WithDescription(
                "This option configures local backup for the state backend, which indicates whether to make "
                    + "backup checkpoint on local disk. If not configured, fallback to "
                    + StateRecoveryOptions.LocalRecovery.Key
                    + ". By default, local backup is deactivated. Local backup currently only covers keyed "
                    + "state backends (including both the EmbeddedRocksDBStateBackend and the "
                    + "HashMapStateBackend).");

    // ------------------------------------------------------------------------
    //  Options related to file merging
    // ------------------------------------------------------------------------

    /// <summary>
    /// Whether to enable merging multiple checkpoint files into one, which will greatly reduce the number of
    /// small checkpoint files. See FLIP-306 for details.
    ///
    /// <para>Note: This is an experimental feature under evaluation, make sure you're aware of the possible
    /// effects of enabling it.</para>
    /// </summary>
    [Experimental]
    [Documentation.Section(Documentation.Sections.CheckpointFileMerging, Position = 1)]
    public static readonly ConfigOption<bool> FileMergingEnabled =
        ConfigOptions.Key("execution.checkpointing.file-merging.enabled")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "Whether to enable merging multiple checkpoint files into one, which will greatly reduce the "
                    + "number of small checkpoint files. This is an experimental feature under evaluation, "
                    + "make sure you're aware of the possible effects of enabling it.");

    /// <summary>
    /// Whether to allow merging data of multiple checkpoints into one physical file. If this option is set to
    /// false, only merge files within checkpoint boundaries. Otherwise, it is possible for the logical files
    /// of different checkpoints to share the same physical file.
    /// </summary>
    [Experimental]
    [Documentation.Section(Documentation.Sections.CheckpointFileMerging, Position = 2)]
    public static readonly ConfigOption<bool> FileMergingAcrossBoundary =
        ConfigOptions.Key("execution.checkpointing.file-merging.across-checkpoint-boundary")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text("Only relevant if %s is enabled.", Code(FileMergingEnabled.Key))
                    .LineBreak()
                    .Text(
                        "Whether to allow merging data of multiple checkpoints into one physical file. If "
                            + "this option is set to false, only merge files within checkpoint boundaries. "
                            + "Otherwise, it is possible for the logical files of different checkpoints to "
                            + "share the same physical file.")
                    .Build());

    /// <summary>The max size of a physical file for merged checkpoints.</summary>
    [Experimental]
    [Documentation.Section(Documentation.Sections.CheckpointFileMerging, Position = 3)]
    public static readonly ConfigOption<MemorySize> FileMergingMaxFileSize =
        ConfigOptions.Key("execution.checkpointing.file-merging.max-file-size")
            .MemoryType()
            .DefaultValue(MemorySize.Parse("32MB"))
            .WithDescription("Max size of a physical file for merged checkpoints.");

    /// <summary>
    /// Whether to use Blocking or Non-Blocking pool for merging physical files. A Non-Blocking pool will
    /// always provide usable physical file without blocking. It may create many physical files if poll file
    /// frequently. When poll a small file from a Blocking pool, it may be blocked until the file is returned.
    /// </summary>
    [Experimental]
    [Documentation.Section(Documentation.Sections.CheckpointFileMerging, Position = 4)]
    public static readonly ConfigOption<bool> FileMergingPoolBlocking =
        ConfigOptions.Key("execution.checkpointing.file-merging.pool-blocking")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "Whether to use Blocking or Non-Blocking pool for merging physical files. A Non-Blocking "
                    + "pool will always provide usable physical file without blocking. It may create many "
                    + "physical files if poll file frequently. When poll a small file from a Blocking pool, "
                    + "it may be blocked until the file is returned.");

    /// <summary>
    /// The upper limit of the file pool size based on the number of subtasks within each TM (only for merging
    /// private state at Task Manager level).
    /// </summary>
    [Experimental]
    [Documentation.ExcludeFromDocumentation]
    public static readonly ConfigOption<int> FileMergingMaxSubtasksPerFile =
        ConfigOptions.Key("execution.checkpointing.file-merging.max-subtasks-per-file")
            .IntType()
            .DefaultValue(4)
            .WithDescription(
                "The upper limit of the file pool size based on the number of subtasks within each TM (only "
                    + "for merging private state at Task Manager level).");

    /// <summary>
    /// Space amplification stands for the magnification of the occupied space compared to the amount of valid
    /// data. The more space amplification is, the more waste of space will be. This configs a space
    /// amplification above which a re-uploading for physical files will be triggered to reclaim space.
    /// </summary>
    [Experimental]
    [Documentation.Section(Documentation.Sections.CheckpointFileMerging, Position = 6)]
    public static readonly ConfigOption<float> FileMergingMaxSpaceAmplification =
        ConfigOptions.Key("execution.checkpointing.file-merging.max-space-amplification")
            .FloatType()
            .DefaultValue(2f)
            .WithDescription(
                "Space amplification stands for the magnification of the occupied space compared to the "
                    + "amount of valid data. The more space amplification is, the more waste of space will "
                    + "be. This configs a space amplification above which a re-uploading for physical files "
                    + "will be triggered to reclaim space. Any value below 1f means disabling the space "
                    + "control.");

    /// <summary>
    /// The checkpointing mode (exactly-once vs. at-least-once).
    ///
    /// <para><b>Note:</b> Instead of accessing this configuration option directly with
    /// <c>config.Get(CheckpointingConsistencyMode)</c>, use <see cref="GetCheckpointingMode"/> which handles
    /// the case when checkpointing is disabled and provides the appropriate default behavior.</para>
    /// </summary>
    public static readonly ConfigOption<CheckpointingMode> CheckpointingConsistencyMode =
        ConfigOptions.Key("execution.checkpointing.mode")
            .EnumType<CheckpointingMode>()
            .DefaultValue(CheckpointingMode.ExactlyOnce)
            .WithDescription("The checkpointing mode (exactly-once vs. at-least-once).");

    public static readonly ConfigOption<TimeSpan> CheckpointingTimeout =
        ConfigOptions.Key("execution.checkpointing.timeout")
            .DurationType()
            .DefaultValue(TimeSpan.FromMinutes(10))
            .WithDescription("The maximum time that a checkpoint may take before being discarded.");

    public static readonly ConfigOption<int> MaxConcurrentCheckpoints =
        ConfigOptions.Key("execution.checkpointing.max-concurrent-checkpoints")
            .IntType()
            .DefaultValue(1)
            .WithDescription(
                "The maximum number of checkpoint attempts that may be in progress at the same time. If this "
                    + "value is n, then no checkpoints will be triggered while n checkpoint attempts are "
                    + "currently in flight. For the next checkpoint to be triggered, one checkpoint attempt "
                    + "would need to finish or expire.");

    public static readonly ConfigOption<TimeSpan> MinPauseBetweenCheckpoints =
        ConfigOptions.Key("execution.checkpointing.min-pause")
            .DurationType()
            .DefaultValue(TimeSpan.Zero)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "The minimal pause between checkpointing attempts. This setting defines how soon the "
                            + "checkpoint coordinator may trigger another checkpoint after it becomes "
                            + "possible to trigger another checkpoint with respect to the maximum number of "
                            + "concurrent checkpoints (see %s).",
                        Code(MaxConcurrentCheckpoints.Key))
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "If the maximum number of concurrent checkpoints is set to one, this setting makes "
                            + "effectively sure that a minimum amount of time passes where no checkpoint is "
                            + "in progress at all.")
                    .Build());

    public static readonly ConfigOption<int> TolerableFailureNumber =
        ConfigOptions.Key("execution.checkpointing.tolerable-failed-checkpoints")
            .IntType()
            .DefaultValue(0)
            .WithDescription(
                "The tolerable checkpoint consecutive failure number. If set to 0, that means we do not "
                    + "tolerance any checkpoint failure. This only applies to the following failure reasons: "
                    + "IOException on the Job Manager, failures in the async phase on the Task Managers and "
                    + "checkpoint expiration due to a timeout. Failures originating from the sync phase on "
                    + "the Task Managers are always forcing failover of an affected task. Other types of "
                    + "checkpoint failures (such as checkpoint being subsumed) are being ignored.");

    public static readonly ConfigOption<Retention> ExternalizedCheckpointRetention =
        ConfigOptions.Key("execution.checkpointing.externalized-checkpoint-retention")
            .EnumType<Retention>()
            .DefaultValue(Retention.NoExternalizedCheckpoints)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "Externalized checkpoints write their meta data out to persistent storage and are "
                            + "not automatically cleaned up when the owning job fails or is suspended "
                            + "(terminating with job status %s or %s). In this case, you have to manually "
                            + "clean up the checkpoint state, both the meta data and actual program state.",
                        Code("JobStatus#FAILED"),
                        Code("JobStatus#SUSPENDED"))
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "The mode defines how an externalized checkpoint should be cleaned up on job "
                            + "cancellation. If you choose to retain externalized checkpoints on "
                            + "cancellation you have to handle checkpoint clean up manually when you cancel "
                            + "the job as well (terminating with job status %s).",
                        Code("JobStatus#CANCELED"))
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "The target directory for externalized checkpoints is configured via %s.",
                        Code(CheckpointsDirectory.Key))
                    .Build());

    public static readonly ConfigOption<TimeSpan> CheckpointingIntervalDuringBacklog =
        ConfigOptions.Key("execution.checkpointing.interval-during-backlog")
            .DurationType()
            .NoDefaultValue()
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "If it is not null and any source reports isProcessingBacklog=true, it is the "
                            + "interval in which checkpoints are periodically scheduled.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "Checkpoint triggering may be delayed by the settings %s and %s.",
                        Code(MaxConcurrentCheckpoints.Key),
                        Code(MinPauseBetweenCheckpoints.Key))
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "Note: if it is not null, the value must either be 0, which means the checkpoint is "
                            + "disabled during backlog, or be larger than or equal to "
                            + "execution.checkpointing.interval.")
                    .Build());

    public static readonly ConfigOption<TimeSpan> CheckpointingInterval =
        ConfigOptions.Key("execution.checkpointing.interval")
            .DurationType()
            .NoDefaultValue()
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text("Gets the interval in which checkpoints are periodically scheduled.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "This setting defines the base interval. Checkpoint triggering may be delayed by the "
                            + "settings %s, %s and %s",
                        Code(MaxConcurrentCheckpoints.Key),
                        Code(MinPauseBetweenCheckpoints.Key),
                        Code(CheckpointingIntervalDuringBacklog.Key))
                    .Build());

    /// <summary>
    /// Enables unaligned checkpoints, which greatly reduce checkpointing times under backpressure.
    ///
    /// <para><b>Note:</b> Instead of accessing this configuration option directly with
    /// <c>config.Get(EnableUnaligned)</c>, use <see cref="IsUnalignedCheckpointEnabled"/> which validates
    /// that the checkpointing mode is <see cref="CheckpointingMode.ExactlyOnce"/> before checking this
    /// setting. Unaligned checkpoints are only supported with exactly-once semantics.</para>
    /// </summary>
    public static readonly ConfigOption<bool> EnableUnaligned =
        ConfigOptions.Key("execution.checkpointing.unaligned.enabled")
            .BooleanType()
            .DefaultValue(false)
            .WithDeprecatedKeys("execution.checkpointing.unaligned")
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "Enables unaligned checkpoints, which greatly reduce checkpointing times under "
                            + "backpressure.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "Unaligned checkpoints contain data stored in buffers as part of the checkpoint "
                            + "state, which allows checkpoint barriers to overtake these buffers. Thus, the "
                            + "checkpoint duration becomes independent of the current throughput as "
                            + "checkpoint barriers are effectively not embedded into the stream of data "
                            + "anymore.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "Unaligned checkpoints can only be enabled if %s is %s and if %s is 1",
                        Code(CheckpointingConsistencyMode.Key),
                        Code(ConfigurationUtils.GetEnumName(CheckpointingMode.ExactlyOnce)),
                        Code(MaxConcurrentCheckpoints.Key))
                    .Build());

    public static readonly ConfigOption<TimeSpan> AlignedCheckpointTimeout =
        ConfigOptions.Key("execution.checkpointing.aligned-checkpoint-timeout")
            .DurationType()
            .DefaultValue(TimeSpan.Zero)
            .WithDeprecatedKeys("execution.checkpointing.alignment-timeout")
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text("Only relevant if %s is enabled.", Code(EnableUnaligned.Key))
                    .LineBreak()
                    .LineBreak()
                    .Text("If timeout is 0, checkpoints will always start unaligned.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "If timeout has a positive value, checkpoints will start aligned. If during "
                            + "checkpointing, checkpoint start delay exceeds this timeout, alignment will "
                            + "timeout and checkpoint barrier will start working as unaligned checkpoint.")
                    .Build());

    public static readonly ConfigOption<bool> ForceUnaligned =
        ConfigOptions.Key("execution.checkpointing.unaligned.forced")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text("Forces unaligned checkpoints, particularly allowing them for iterative jobs.")
                    .Build());

    /// <summary>
    /// Allows unaligned checkpoints to skip timers that are currently being fired.
    ///
    /// <para><b>Note:</b> Instead of accessing this configuration option directly with
    /// <c>config.Get(EnableUnalignedInterruptibleTimers)</c>, use
    /// <see cref="IsUnalignedCheckpointInterruptibleTimersEnabled"/> which validates that unaligned
    /// checkpoints are enabled before checking this setting.</para>
    /// </summary>
    [Experimental]
    public static readonly ConfigOption<bool> EnableUnalignedInterruptibleTimers =
        ConfigOptions.Key("execution.checkpointing.unaligned.interruptible-timers.enabled")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "Allows unaligned checkpoints to skip timers that are currently being fired. For this "
                    + "feature to be enabled, it must be also supported by the operator. Currently this is "
                    + "supported by all TableStreamOperators and CepOperator.");

    public static readonly ConfigOption<bool> EnableCheckpointsAfterTasksFinish =
        ConfigOptions.Key("execution.checkpointing.checkpoints-after-tasks-finish")
            .BooleanType()
            .DefaultValue(true)
            .WithDeprecatedKeys("execution.checkpointing.checkpoints-after-tasks-finish.enabled")
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "Feature toggle for enabling checkpointing even if some of tasks have finished. "
                            + "Before you enable it, please take a look at %s ",
                        Link(
                            "{{.Site.BaseURL}}{{.Site.LanguagePrefix}}/docs/dev/datastream/"
                                + "fault-tolerance/checkpointing/"
                                + "#checkpointing-with-parts-of-the-graph-finished",
                            "the important considerations"))
                    .Build());

    public static readonly ConfigOption<bool> PauseSourcesUntilFirstCheckpoint =
        ConfigOptions.Key("pipeline.sources.pause-until-first-checkpoint")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "Don't pull any data from sources until the first checkpoint is triggered. This might be "
                    + "helpful in reducing recovery times in cases where recovered records from unaligned "
                    + "checkpoint compete with new incoming records for processing. Incompatible with value "
                    + "0 (disabled) for "
                    + CheckpointingIntervalDuringBacklog.Key);

    // TODO: deprecated
    // Currently, both two file merging mechanism can work simultaneously:
    //  1. If UnalignedMaxSubtasksPerChannelStateFile=1 and
    // execution.checkpointing.file-merging.enabled: true, only the unified file merging mechanism takes
    // effect.
    //  2. if UnalignedMaxSubtasksPerChannelStateFile>1 and
    // execution.checkpointing.file-merging.enabled: false, only the current mechanism takes effect.
    //  3. if UnalignedMaxSubtasksPerChannelStateFile>1 and
    // execution.checkpointing.file-merging.enabled: true, both two mechanism take effect.
    public static readonly ConfigOption<int> UnalignedMaxSubtasksPerChannelStateFile =
        ConfigOptions.Key("execution.checkpointing.unaligned.max-subtasks-per-channel-state-file")
            .IntType()
            .DefaultValue(5)
            .WithDescription(
                "Defines the maximum number of subtasks that share the same channel state file. It can "
                    + "reduce the number of small files when enable unaligned checkpoint. Each subtask will "
                    + "create a new channel state file when this is configured to 1.");

    [Experimental]
    [Documentation.Section(Documentation.Sections.CommonCheckpointing)]
    public static readonly ConfigOption<bool> UnalignedRecoverOutputOnDownstream =
        ConfigOptions.Key("execution.checkpointing.unaligned.recover-output-on-downstream.enabled")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "Whether recovering output buffers of upstream task on downstream task directly when job "
                    + "restores from the unaligned checkpoint.");

    [Experimental]
    [Documentation.Section(Documentation.Sections.CommonCheckpointing)]
    public static readonly ConfigOption<bool> CheckpointingDuringRecoveryEnabled =
        ConfigOptions.Key("execution.checkpointing.during-recovery.enabled")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "Whether to enable checkpointing during recovery from an unaligned checkpoint. When "
                            + "enabled, the job can take checkpoints while still recovering channel state "
                            + "(inflight data) from a previous unaligned checkpoint. This avoids the need to "
                            + "wait for full recovery before the first checkpoint can be triggered, which "
                            + "reduces the window of vulnerability to failures during recovery.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "This option requires %s to be enabled. It does not require unaligned checkpoints to "
                            + "be currently enabled, because a job may restore from an unaligned checkpoint "
                            + "while having unaligned checkpoints disabled for the new execution.",
                        Code(UnalignedRecoverOutputOnDownstream.Key))
                    .Build());

    /// <summary>
    /// Determines whether checkpointing is enabled based on the configuration.
    ///
    /// <para>Checkpointing is considered enabled if a valid checkpointing interval is configured (i.e., the
    /// interval value is greater than 0 milliseconds). If no checkpointing interval is specified or if the
    /// interval is 0 or negative, checkpointing is considered disabled.</para>
    /// </summary>
    /// <param name="config">the configuration to check</param>
    /// <returns><c>true</c> if checkpointing is enabled, <c>false</c> otherwise</returns>
    [Internal]
    public static bool IsCheckpointingEnabled(Configuration config)
    {
        if (config.Get(ExecutionOptions.RuntimeMode) == RuntimeExecutionMode.Batch)
        {
            return false;
        }

        return config.TryGet(CheckpointingInterval, out TimeSpan interval)
            && TimeUtils.ToMillis(interval) > 0;
    }

    /// <summary>
    /// Gets the checkpointing mode from the configuration.
    ///
    /// <para>If checkpointing is enabled, this method returns the configured consistency mode
    /// (<see cref="CheckpointingMode.ExactlyOnce"/> or <see cref="CheckpointingMode.AtLeastOnce"/>). If
    /// checkpointing is disabled, it returns <see cref="CheckpointingMode.AtLeastOnce"/> as the default mode
    /// since the "at-least-once" input handler is slightly more efficient when checkpoints are not being
    /// performed.</para>
    /// </summary>
    /// <param name="config">the configuration to check</param>
    /// <returns>the checkpointing mode based on the configuration</returns>
    /// <seealso cref="IsCheckpointingEnabled"/>
    [Internal]
    public static CheckpointingMode GetCheckpointingMode(Configuration config) =>
        // the "at-least-once" input handler is slightly cheaper (in the absence of checkpoints), so we use
        // that one if checkpointing is not enabled
        IsCheckpointingEnabled(config)
            ? config.Get(CheckpointingConsistencyMode)
            : CheckpointingMode.AtLeastOnce;

    /// <summary>
    /// Determines whether unaligned checkpoints are enabled based on the configuration.
    ///
    /// <para>Unaligned checkpoints can only be enabled when the checkpointing mode is set to
    /// <see cref="CheckpointingMode.ExactlyOnce"/>. If the mode is
    /// <see cref="CheckpointingMode.AtLeastOnce"/>, unaligned checkpoints are not supported and this method
    /// will return <c>false</c>.</para>
    ///
    /// <para>When the checkpointing mode is exactly-once, this method returns the value of the
    /// <see cref="EnableUnaligned"/> configuration option.</para>
    /// </summary>
    /// <param name="config">the configuration to check</param>
    /// <returns><c>true</c> if unaligned checkpoints are enabled and supported, <c>false</c>
    /// otherwise</returns>
    /// <seealso cref="GetCheckpointingMode"/>
    [Internal]
    public static bool IsUnalignedCheckpointEnabled(Configuration config) =>
        GetCheckpointingMode(config) == CheckpointingMode.ExactlyOnce && config.Get(EnableUnaligned);

    /// <summary>
    /// Determines whether unaligned checkpoints with interruptible timers are enabled based on the
    /// configuration.
    ///
    /// <para>Unaligned checkpoints with interruptible timers can only be enabled when:</para>
    ///
    /// <list type="number">
    ///   <item><description>Unaligned checkpoints are enabled (see
    ///   <see cref="IsUnalignedCheckpointEnabled"/>)</description></item>
    ///   <item><description>The <see cref="EnableUnalignedInterruptibleTimers"/> option is set to
    ///   <c>true</c></description></item>
    /// </list>
    ///
    /// <para>If unaligned checkpoints are not enabled, this method will return <c>false</c> regardless of the
    /// interruptible timers setting.</para>
    /// </summary>
    /// <param name="config">the configuration to check</param>
    /// <returns><c>true</c> if unaligned checkpoints with interruptible timers are enabled, <c>false</c>
    /// otherwise</returns>
    /// <seealso cref="IsUnalignedCheckpointEnabled"/>
    [Internal]
    public static bool IsUnalignedCheckpointInterruptibleTimersEnabled(Configuration config) =>
        IsUnalignedCheckpointEnabled(config) && config.Get(EnableUnalignedInterruptibleTimers);

    /// <summary>
    /// Determines whether unaligned checkpoint support during recovery is enabled.
    ///
    /// <para>This feature requires <see cref="UnalignedRecoverOutputOnDownstream"/> to be enabled. Note that
    /// it does not require unaligned checkpoints to be currently enabled, because a job may restore from an
    /// unaligned checkpoint while having unaligned checkpoints disabled for the new execution.</para>
    /// </summary>
    /// <param name="config">the configuration to check</param>
    /// <returns><c>true</c> if unaligned checkpointing during recovery is enabled, <c>false</c>
    /// otherwise</returns>
    [Internal]
    public static bool IsCheckpointingDuringRecoveryEnabled(Configuration config) =>
        config.Get(UnalignedRecoverOutputOnDownstream) && config.Get(CheckpointingDuringRecoveryEnabled);
}
