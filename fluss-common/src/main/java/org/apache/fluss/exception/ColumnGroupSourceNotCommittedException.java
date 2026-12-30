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

package org.apache.fluss.exception;

import org.apache.fluss.annotation.PublicEvolving;

/**
 * Thrown when an {@code appendColumns} write starts at the right offset but its last row is at or
 * beyond the base log high watermark: the base rows it enriches are not committed yet. This is a
 * transient condition (for example right after a leader change, while the new leader's high
 * watermark trails), distinct from an offset mismatch: the same batch can be retried unchanged once
 * the base high watermark has advanced.
 *
 * @since 0.10
 */
@PublicEvolving
public class ColumnGroupSourceNotCommittedException extends RetriableException {
    private static final long serialVersionUID = 1L;

    public ColumnGroupSourceNotCommittedException(String message) {
        super(message);
    }

    public ColumnGroupSourceNotCommittedException(String message, Throwable cause) {
        super(message, cause);
    }
}
