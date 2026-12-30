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

using System.Globalization;

namespace FlinkNet.Runtime.Metrics;

/// <summary>Collection of metric names.</summary>
public static class MetricNames
{
    public const string SuffixRate = "PerSecond";

    public const string IoNumRecordsIn = "numRecordsIn";
    public const string IoNumRecordsOut = "numRecordsOut";
    public const string IoNumRecordsInRate = IoNumRecordsIn + SuffixRate;
    public const string IoNumRecordsOutRate = IoNumRecordsOut + SuffixRate;

    public const string IoNumBytesIn = "numBytesIn";
    public const string IoNumBytesOut = "numBytesOut";
    public const string IoNumBytesInRate = IoNumBytesIn + SuffixRate;
    public const string IoNumBytesOutRate = IoNumBytesOut + SuffixRate;

    public const string IoNumBuffersIn = "numBuffersIn";
    public const string IoNumBuffersOut = "numBuffersOut";
    public const string IoNumBuffersOutRate = IoNumBuffersOut + SuffixRate;

    public const string IoCurrentInputWatermark = "currentInputWatermark";
    public const string IoCurrentInputWatermarkPatern = "currentInput{0}Watermark";
    public const string IoCurrentOutputWatermark = "currentOutputWatermark";

    public const string NumFiredTimers = "numFiredTimers";
    public const string NumFiredTimersRate = "numFiredTimers" + SuffixRate;

    public const string NumRunningJobs = "numRunningJobs";
    public const string TaskSlotsAvailable = "taskSlotsAvailable";
    public const string TaskSlotsTotal = "taskSlotsTotal";
    public const string NumRegisteredTaskManagers = "numRegisteredTaskManagers";
    public const string NumPendingTaskManagers = "numPendingTaskManagers";

    public const string NumRestarts = "numRestarts";
    public const string NumRescales = "numRescales";

    public const string MemoryUsed = "Used";
    public const string MemoryCommitted = "Committed";
    public const string MemoryMax = "Max";

    public const string FileDescriptorMax = "Max";
    public const string FileDescriptorOpen = "Open";

    public const string IsBackPressured = "isBackPressured";

    public const string CheckpointAlignmentTime = "checkpointAlignmentTime";
    public const string CheckpointStartDelayTime = "checkpointStartDelayNanos";
    public const string InitializationTime = "initializationTime";

    public const string MailboxStartDuration = "MailboxStartDurationMs";
    public const string ReadOutputDataDuration = "ReadOutputDataDurationMs";
    public const string InitializeStateDuration = "InitializeStateDurationMs";
    public const string GateRestoreDuration = "GateRestoreDurationMs";
    public const string DownloadStateDuration = "DownloadStateDurationMs";
    public const string RestoreStateDuration = "RestoreStateDurationMs";
    public const string RestoredStateSize = "RestoredStateSizeBytes";
    public const string RestoreAsyncCompactionDuration = "RestoreAsyncCompactionDurationMs";

    public const string StartWorkerFailureRate = "startWorkFailure" + SuffixRate;

    public static string CurrentInputWatermarkName(int index) =>
        string.Format(CultureInfo.InvariantCulture, IoCurrentInputWatermarkPatern, index);

    public const string TaskIdleTime = "idleTimeMs" + SuffixRate;
    public const string TaskBusyTime = "busyTimeMs" + SuffixRate;
    public const string TaskBackPressuredTime = "backPressuredTimeMs" + SuffixRate;
    public const string AccTaskIdleTime = "accumulateIdleTimeMs";
    public const string AccTaskBusyTime = "accumulateBusyTimeMs";
    public const string AccTaskBackPressuredTime = "accumulateBackPressuredTimeMs";
    public const string TaskSoftBackPressuredTime = "softBackPressuredTimeMs" + SuffixRate;
    public const string TaskHardBackPressuredTime = "hardBackPressuredTimeMs" + SuffixRate;
    public const string ChangelogBusyTime = "changelogBusyTimeMs" + SuffixRate;
    public const string TaskMaxSoftBackPressuredTime = "maxSoftBackPressureTimeMs";
    public const string TaskMaxHardBackPressuredTime = "maxHardBackPressureTimeMs";

    public const string EstimatedTimeToConsumeBuffers = "estimatedTimeToConsumeBuffersMs";
    public const string DebloatedBufferSize = "debloatedBufferSize";

    // FLIP-33 sink
    public const string NumRecordsOutErrors = "numRecordsOutErrors";
    public const string NumRecordsSendErrors = "numRecordsSendErrors";
    public const string CurrentSendTime = "currentSendTime";
    public const string NumRecordsSend = "numRecordsSend";
    public const string NumBytesSend = "numBytesSend";

    // FLIP-33 source
    public const string NumRecordsInErrors = "numRecordsInErrors";
    public const string CurrentFetchEventTimeLag = "currentFetchEventTimeLag";
    public const string CurrentEmitEventTimeLag = "currentEmitEventTimeLag";
    public const string WatermarkLag = "watermarkLag";
    public const string PendingRecords = "pendingRecords";
    public const string PendingBytes = "pendingBytes";
    public const string SourceIdleTime = "sourceIdleTime";

    // FLIP-182 (watermark alignment)
    public const string WatermarkAlignmentDrift = "watermarkAlignmentDrift";

    public const string MailboxThroughput = "mailboxMailsPerSecond";
    public const string MailboxLatency = "mailboxLatencyMs";
    public const string MailboxSize = "mailboxQueueSize";

    // speculative execution
    public const string NumSlowExecutionVertices = "numSlowExecutionVertices";
    public const string NumEffectiveSpeculativeExecutions = "numEffectiveSpeculativeExecutions";

    // FLIP-221 for caches
    public const string HitCount = "hitCount";
    public const string MissCount = "missCount";
    public const string LoadCount = "loadCount";
    public const string NumLoadFailures = "numLoadFailures";
    public const string LatestLoadTime = "latestLoadTime";
    public const string NumCachedRecords = "numCachedRecords";
    public const string NumCachedBytes = "numCachedBytes";

    // FLIP-27 for split enumerator
    public const string UnassignedSplits = "unassignedSplits";

    // FLIP-371 for sink committer
    public const string TotalCommittables = "totalCommittables";
    public const string SuccessfulCommittables = "successfulCommittables";
    public const string AlreadyCommittedCommittables = "alreadyCommittedCommittables";
    public const string FailedCommittables = "failedCommittables";
    public const string RetriedCommittables = "retriedCommittables";
    public const string PendingCommittables = "pendingCommittables";

    // FLIP-513 split level metrics
    public const string SplitCurrentWatermark = "currentWatermark";
    public const string SplitActiveTime = "activeTimeMs" + SuffixRate;
    public const string SplitPausedTime = "pausedTimeMs" + SuffixRate;
    public const string SplitIdleTime = "idleTimeMs" + SuffixRate;
    public const string AccSplitPausedTime = "accumulatedPausedTimeMs";
    public const string AccSplitActiveTime = "accumulatedActiveTimeMs";
    public const string AccSplitIdleTime = "accumulatedIdleTimeMs";
}
