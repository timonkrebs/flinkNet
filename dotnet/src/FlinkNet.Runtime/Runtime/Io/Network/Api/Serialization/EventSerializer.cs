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

using FlinkNet.Core.Execution;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.State;
using FlinkNet.Util;
using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;

namespace FlinkNet.Runtime.Io.Network.Api.Serialization;

/// <summary>Utility class to serialize and deserialize task events.</summary>
public static class EventSerializer
{
    // ------------------------------------------------------------------------
    //  Constants
    // ------------------------------------------------------------------------

    private const int EndOfPartitionEventCode = 0;

    private const int CheckpointBarrierEventCode = 1;

    private const int EndOfSuperstepEventCode = 2;

    private const int OtherEventCode = 3;

    private const int CancelCheckpointMarkerEventCode = 4;

    private const int EndOfOutputChannelStateEventCode = 5;

    private const int AnnouncementEventCode = 6;

    private const int VirtualChannelSelectorEventCode = 7;

    private const int EndOfUserRecordsEventCode = 8;

    private const int EndOfSegmentCode = 9;

    private const int RecoveryMetadataCode = 10;

    private const int GeneralizedWatermarkEventCode = 11;

    private const int EndOfInputChannelStateEventCode = 12;

    private const byte CheckpointTypeCheckpoint = 0;

    private const byte CheckpointTypeSavepoint = 1;

    private const byte CheckpointTypeSavepointSuspend = 2;

    private const byte CheckpointTypeSavepointTerminate = 3;

    private const byte CheckpointTypeFullCheckpoint = 4;

    private const byte SavepointFormatCanonical = 0;

    private const byte SavepointFormatNative = 1;

    // ------------------------------------------------------------------------
    //  Serialization Logic
    // ------------------------------------------------------------------------

    public static byte[] ToSerializedEvent(AbstractEvent @event)
    {
        var output = new DataOutputSerializer(128);
        Write(@event, output);
        return output.GetCopyOfBuffer();
    }

    /// <exception cref="IOException">if the bytes are not those of an event</exception>
    public static AbstractEvent FromSerializedEvent(ReadOnlySpan<byte> serializedEvent) =>
        Read(new DataInputDeserializer(serializedEvent.ToArray()));

    private static void Write(AbstractEvent @event, DataOutputSerializer output)
    {
        switch (@event)
        {
            case EndOfPartitionEvent:
                output.WriteInt(EndOfPartitionEventCode);
                break;
            case CheckpointBarrier barrier:
                output.WriteInt(CheckpointBarrierEventCode);
                WriteCheckpointBarrier(barrier, output);
                break;
            case EndOfSuperstepEvent:
                output.WriteInt(EndOfSuperstepEventCode);
                break;
            case EndOfOutputChannelStateEvent:
                output.WriteInt(EndOfOutputChannelStateEventCode);
                break;
            case EndOfInputChannelStateEvent:
                output.WriteInt(EndOfInputChannelStateEventCode);
                break;
            case EndOfData endOfData:
                output.WriteInt(EndOfUserRecordsEventCode);
                output.WriteByte((int)endOfData.StopMode);
                break;
            case CancelCheckpointMarker marker:
                output.WriteInt(CancelCheckpointMarkerEventCode);
                output.WriteLong(marker.CheckpointId);
                break;
            case EventAnnouncement announcement:
                output.WriteInt(AnnouncementEventCode);
                output.WriteInt(announcement.SequenceNumber);
                Write(announcement.AnnouncedEvent, output);
                break;
            case SubtaskConnectionDescriptor selector:
                output.WriteInt(VirtualChannelSelectorEventCode);
                output.WriteInt(selector.InputSubtaskIndex);
                output.WriteInt(selector.OutputSubtaskIndex);
                break;
            case EndOfSegmentEvent:
                output.WriteInt(EndOfSegmentCode);
                break;
            case RecoveryMetadata recoveryMetadata:
                output.WriteInt(RecoveryMetadataCode);
                output.WriteInt(recoveryMetadata.FinalBufferSubpartitionId);
                break;
            case WatermarkEvent watermarkEvent:
                output.WriteInt(GeneralizedWatermarkEventCode);
                watermarkEvent.Write(output);
                break;
            default:
                output.WriteInt(OtherEventCode);
                InstantiationUtil.WriteTypeName(output, @event.GetType());
                try
                {
                    @event.Write(output);
                }
                catch (IOException e)
                {
                    throw new IOException("Error while serializing event.", e);
                }
                break;
        }
    }

    private static AbstractEvent Read(DataInputDeserializer input)
    {
        if (input.Available < sizeof(int))
        {
            throw new IOException("Incomplete event");
        }

        int type = input.ReadInt();
        switch (type)
        {
            case EndOfPartitionEventCode:
                return EndOfPartitionEvent.Instance;
            case CheckpointBarrierEventCode:
                return ReadCheckpointBarrier(input);
            case EndOfSuperstepEventCode:
                return EndOfSuperstepEvent.Instance;
            case EndOfOutputChannelStateEventCode:
                return EndOfOutputChannelStateEvent.Instance;
            case EndOfInputChannelStateEventCode:
                return EndOfInputChannelStateEvent.Instance;
            case EndOfUserRecordsEventCode:
                return new EndOfData(ReadEnum<StopMode>(input));
            case CancelCheckpointMarkerEventCode:
                return new CancelCheckpointMarker(input.ReadLong());
            case AnnouncementEventCode:
                int sequenceNumber = input.ReadInt();
                return new EventAnnouncement(Read(input), sequenceNumber);
            case VirtualChannelSelectorEventCode:
                return new SubtaskConnectionDescriptor(input.ReadInt(), input.ReadInt());
            case EndOfSegmentCode:
                return EndOfSegmentEvent.Instance;
            case RecoveryMetadataCode:
                return new RecoveryMetadata(input.ReadInt());
            case GeneralizedWatermarkEventCode:
                var watermarkEvent = new WatermarkEvent();
                watermarkEvent.Read(input);
                return watermarkEvent;
            case OtherEventCode:
                try
                {
                    var @event = InstantiationUtil.Instantiate<AbstractEvent>(input.ReadUTF());
                    @event.Read(input);
                    return @event;
                }
                catch (Exception e)
                {
                    throw new IOException("Error while deserializing or instantiating event.", e);
                }
            default:
                throw new IOException("Corrupt byte stream for event");
        }
    }

    private static void WriteCheckpointBarrier(CheckpointBarrier barrier, DataOutputSerializer output)
    {
        CheckpointOptions checkpointOptions = barrier.CheckpointOptions;

        output.WriteLong(barrier.Id);
        output.WriteLong(barrier.Timestamp);

        // we do not use the numbers of the enum here to make the serialization robust against changes in the
        // enum (such as changes in the order of the values)
        ISnapshotType snapshotType = checkpointOptions.CheckpointType;
        if (snapshotType is SavepointType savepointType)
        {
            WriteSavepointType(savepointType, output);
        }
        else if (snapshotType.Equals(CheckpointType.Checkpoint))
        {
            output.WriteByte(CheckpointTypeCheckpoint);
        }
        else if (snapshotType.Equals(CheckpointType.FullCheckpoint))
        {
            output.WriteByte(CheckpointTypeFullCheckpoint);
        }
        else
        {
            throw new IOException("Unknown checkpoint type: " + snapshotType);
        }

        CheckpointStorageLocationReference targetLocation = checkpointOptions.TargetLocation;
        if (targetLocation.IsDefaultReference)
        {
            output.WriteInt(-1);
        }
        else
        {
            output.WriteInt(targetLocation.ReferenceBytes.Length);
            output.Write(targetLocation.ReferenceBytes);
        }
        output.WriteByte((int)checkpointOptions.Alignment);
        output.WriteLong(checkpointOptions.AlignedCheckpointTimeout);
    }

    private static void WriteSavepointType(SavepointType savepointType, DataOutputSerializer output)
    {
        output.WriteByte(savepointType.PostCheckpointAction switch
        {
            PostCheckpointAction.None => CheckpointTypeSavepoint,
            PostCheckpointAction.Suspend => CheckpointTypeSavepointSuspend,
            PostCheckpointAction.Terminate => CheckpointTypeSavepointTerminate,
            _ => throw new IOException("Unknown savepoint type: " + savepointType),
        });

        output.WriteByte(savepointType.FormatType switch
        {
            SavepointFormatType.Canonical => SavepointFormatCanonical,
            SavepointFormatType.Native => SavepointFormatNative,
            _ => throw new IOException("Unknown savepoint format type: " + savepointType),
        });
    }

    private static CheckpointBarrier ReadCheckpointBarrier(DataInputDeserializer input)
    {
        long id = input.ReadLong();
        long timestamp = input.ReadLong();

        byte checkpointTypeCode = input.ReadByte();
        ISnapshotType snapshotType = checkpointTypeCode switch
        {
            CheckpointTypeCheckpoint => CheckpointType.Checkpoint,
            CheckpointTypeFullCheckpoint => CheckpointType.FullCheckpoint,
            CheckpointTypeSavepoint => SavepointType.Savepoint(ReadSavepointFormatType(input)),
            CheckpointTypeSavepointSuspend => SavepointType.Suspend(ReadSavepointFormatType(input)),
            CheckpointTypeSavepointTerminate => SavepointType.Terminate(ReadSavepointFormatType(input)),
            _ => throw new IOException("Unknown checkpoint type code: " + checkpointTypeCode),
        };

        CheckpointStorageLocationReference locationReference;
        int locationReferenceLength = input.ReadInt();
        if (locationReferenceLength == -1)
        {
            locationReference = CheckpointStorageLocationReference.Default;
        }
        else if (locationReferenceLength <= 0 || locationReferenceLength > input.Available)
        {
            throw new IOException("Corrupt location of a checkpoint");
        }
        else
        {
            byte[] bytes = new byte[locationReferenceLength];
            input.ReadFully(bytes);
            locationReference = new CheckpointStorageLocationReference(bytes);
        }

        var alignmentType = ReadEnum<CheckpointOptions.AlignmentType>(input);
        long alignedCheckpointTimeout = input.ReadLong();

        return new CheckpointBarrier(
            id,
            timestamp,
            new CheckpointOptions(snapshotType, locationReference, alignmentType, alignedCheckpointTimeout));
    }

    private static SavepointFormatType ReadSavepointFormatType(DataInputDeserializer input)
    {
        byte formatTypeCode = input.ReadByte();
        return formatTypeCode switch
        {
            SavepointFormatCanonical => SavepointFormatType.Canonical,
            SavepointFormatNative => SavepointFormatType.Native,
            _ => throw new IOException("Unknown savepoint format type code: " + formatTypeCode),
        };
    }

    private static T ReadEnum<T>(DataInputDeserializer input)
        where T : struct, Enum
    {
        byte number = input.ReadByte();
        T[] values = Enum.GetValues<T>();
        return number < values.Length
            ? values[number]
            : throw new IOException($"Unknown {typeof(T).Name}: {number}");
    }

    // ------------------------------------------------------------------------
    // Buffer helpers
    // ------------------------------------------------------------------------

    public static IBuffer ToBuffer(AbstractEvent @event, bool hasPriority)
    {
        MemorySegment data = MemorySegmentFactory.Wrap(ToSerializedEvent(@event));
        return new NetworkBuffer(
            data,
            FreeingBufferRecycler.Instance,
            BufferDataTypes.GetDataType(@event, hasPriority),
            data.Size);
    }

    /// <remarks>PORT NOTE: Java's buffer can have some more bytes at its end, which do not belong to the
    /// event.</remarks>
    public static BufferConsumer ToBufferConsumer(AbstractEvent @event, bool hasPriority)
    {
        IBuffer buffer = ToBuffer(@event, hasPriority);
        return new BufferConsumer(buffer, buffer.Size);
    }

    public static AbstractEvent FromBuffer(IBuffer buffer) => FromSerializedEvent(buffer.GetReadableSpan());
}
