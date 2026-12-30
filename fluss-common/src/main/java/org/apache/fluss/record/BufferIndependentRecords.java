/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.record;

import org.apache.fluss.annotation.Internal;

/**
 * Marks an iterator over the records of a {@link LogRecordBatch} that, once created, no longer
 * reads the memory the batch lies in: the records were decoded into memory of the read context
 * (Arrow vectors). Such an iterator, and the records it returned, stay valid after the buffer of
 * the batch is released, until the iterator is closed.
 *
 * <p>Iterators without this marker read the batch memory lazily and must not outlive it.
 */
@Internal
public interface BufferIndependentRecords {}
