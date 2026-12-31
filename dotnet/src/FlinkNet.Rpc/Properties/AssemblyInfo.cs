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

using System.Runtime.CompilerServices;

// Java's package-private types become "internal" in the port; make them visible to the test
// assembly, mirroring how the Java tests live in the same package as the classes under test.
[assembly: InternalsVisibleTo("FlinkNet.Rpc.Tests")]

// The timers of a task use the same thread as those of the RPC service.
[assembly: InternalsVisibleTo("FlinkNet.Runtime")]
[assembly: InternalsVisibleTo("FlinkNet.Runtime.Tests")]
