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
using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>Constants of <see cref="InternalTimerServiceSerializationProxy{TKey}"/>.</summary>
[Internal]
public static class InternalTimerServiceSerializationProxy
{
    /// <summary>The current version of the format.</summary>
    public const int CurrentVersion = 2;
}

/// <summary>Serialization proxy for the timer services for a given key-group.</summary>
/// <param name="timerServicesManager">The key-group timer services to write / read.</param>
/// <param name="keyGroupIdx">The key group</param>
/// <typeparam name="TKey">Type of the keys to which timers are scoped.</typeparam>
[Internal]
public class InternalTimerServiceSerializationProxy<TKey>(
    InternalTimeServiceManagerImpl<TKey> timerServicesManager, int keyGroupIdx)
    : PostVersionedIOReadableWritable
{
    public override int Version => InternalTimerServiceSerializationProxy.CurrentVersion;

    public override int[] GetCompatibleVersions() => [Version, 1];

    public override void Write(IDataOutputView output)
    {
        base.Write(output);
        IReadOnlyDictionary<string, InternalTimerServiceImpl> registeredTimerServices =
            timerServicesManager.RegisteredTimerServices;

        output.WriteInt(registeredTimerServices.Count);
        foreach ((string serviceName, InternalTimerServiceImpl timerService) in registeredTimerServices)
        {
            output.WriteUTF(serviceName);
            timerService.GetSnapshotWriter(Version, keyGroupIdx).WriteTimersSnapshot(output);
        }
    }

    protected override void Read(IDataInputView input, bool wasVersioned)
    {
        int noOfTimerServices = input.ReadInt();
        int readerVersion = wasVersioned ? GetReadVersion() : InternalTimersSnapshotReaderWriters.NoVersion;

        for (int i = 0; i < noOfTimerServices; i++)
        {
            string serviceName = input.ReadUTF();
            InternalTimersSnapshot restoredTimersSnapshot =
                InternalTimersSnapshotReaderWriters
                    .GetReaderForVersion(readerVersion)
                    .ReadTimersSnapshot(input);
            restoredTimersSnapshot
                .RegisterOrGetTimerService(timerServicesManager, serviceName)
                .RestoreTimersForKeyGroup(restoredTimersSnapshot, keyGroupIdx);
        }
    }
}
