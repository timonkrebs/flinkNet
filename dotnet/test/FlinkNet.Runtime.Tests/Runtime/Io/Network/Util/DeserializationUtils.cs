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

using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Tests.TestUtils.Serialization.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Util;

/// <summary>Utility class to help deserialization for testing.</summary>
public static class DeserializationUtils
{
    /// <summary>Iterates over the provided records to deserialize, verifies the results and stats the number
    /// of full records.</summary>
    /// <param name="records">records to be deserialized</param>
    /// <param name="deserializer">the record deserializer</param>
    /// <returns>the number of full deserialized records</returns>
    public static int DeserializeRecords(
        Queue<ISerializationTestType> records, IRecordDeserializer<ISerializationTestType> deserializer)
    {
        int deserializedRecords = 0;

        while (records.TryPeek(out ISerializationTestType? expected))
        {
            ISerializationTestType actual = CreateInstance(expected);

            DeserializationResult result = deserializer.GetNextRecord(actual);

            if (result.IsFullRecord())
            {
                Assert.Equal(expected, actual);
                records.Dequeue();
                deserializedRecords++;
            }

            if (result.IsBufferConsumed())
            {
                break;
            }
        }

        return deserializedRecords;
    }

    /// <summary>Creates an empty record of the same type.</summary>
    public static ISerializationTestType CreateInstance(ISerializationTestType record) =>
        (ISerializationTestType)Activator.CreateInstance(record.GetType())!;
}
