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

using FlinkNet.Runtime.Execution;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>
/// Network-stack level Exception to notify remote receiver about a failed partition producer.
///
/// <para>PORT NOTE: Java stores the cause as a <c>SerializedThrowable</c>, so that a remote receiver can read
/// it also without its class. The port will need something like this when it sends exceptions to other
/// machines.</para>
/// </summary>
/// <param name="cause">The cause of the producer failure.</param>
public class ProducerFailedException(Exception cause) : CancelTaskException(cause)
{
}
