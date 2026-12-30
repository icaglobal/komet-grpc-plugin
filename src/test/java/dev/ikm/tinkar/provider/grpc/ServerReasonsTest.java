/*
 * Copyright © 2015 Integrated Knowledge Management (support@ikm.dev)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.ikm.tinkar.provider.grpc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ServerReasonsTest {

    @ParameterizedTest
    @ValueSource(strings = {
            "read past EOF: MemorySegmentIndexInput(path=\"/srv/data/lucene/_3.fdt\")",
            "/srv/data/lucene/_3.fdt",
            "Could not open file:///srv/data/store",
            "No such file: ~/data/lucene/write.lock",
            "C:\\data\\lucene is locked",
            "\\\\host\\share is locked",
            "java.io.IOException",
            "NullPointerException",
            "Cannot invoke \"org.apache.lucene.index.IndexReader.maxDoc()\"",
            " "})
    void exceptionTextIsReplaced(String reason) {
        assertEquals(ServerReasons.SERVER_PROBLEM, ServerReasons.forUser(reason));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "No entities to commit",
            "the store is read-only",
            "Commit 'Edit 5 mg/mL dose' has 1 new stamp(s) by another author than A User (3b0cd8a2-6a2c-4a5e-8d6b-0f4c5a1f2e11),"
                    + " the one signed in: User (f7495b58-6630-3499-a44e-2052b5fcf06c)"})
    void aReasonWrittenForPeopleIsKept(String reason) {
        assertEquals(reason, ServerReasons.forUser(reason));
    }

    @Test
    void noReasonIsAProblemOnTheServer() {
        assertEquals(ServerReasons.SERVER_PROBLEM, ServerReasons.forUser((String) null));
    }
}
