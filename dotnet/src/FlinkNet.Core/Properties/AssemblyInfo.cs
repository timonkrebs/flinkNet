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
[assembly: InternalsVisibleTo("FlinkNet.Core.Tests")]

// The state backends need the exact types of serializers and state descriptors, where Java's generics are
// erased, and the hash codes of keys. This is not for users, so it is internal as well. The same is true for
// some helpers for threads.
[assembly: InternalsVisibleTo("FlinkNet.Rpc")]
[assembly: InternalsVisibleTo("FlinkNet.Runtime")]
[assembly: InternalsVisibleTo("FlinkNet.Runtime.Tests")]
