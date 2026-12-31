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
 * Thrown when the record batches of an {@code appendColumns} request (FIP-45) cannot be stored as
 * rows of the column group: a batch is corrupt, is not in the format of the column group's log,
 * names a schema that is not one of the table's or that does not have the group, holds no row, or
 * does not have the shape of the group's rows. Nothing of the request was written for the bucket.
 * The same request fails again, so it is not retriable.
 */
@PublicEvolving
public class InvalidColumnGroupRecordsException extends ApiException {

    private static final long serialVersionUID = 1L;

    public InvalidColumnGroupRecordsException(String message) {
        super(message);
    }

    public InvalidColumnGroupRecordsException(String message, Throwable cause) {
        super(message, cause);
    }
}
