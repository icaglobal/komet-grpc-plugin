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

import io.grpc.StatusRuntimeException;

import java.util.regex.Pattern;

/**
 * What the user is told of the reason a server gives for a failure.
 *
 * <p>A reason written for people, that another author may not commit for one, is passed on. An older
 * server also sends the text of its exceptions, which can name files on its disk and means nothing to
 * the user, so a reason with a path or a Java name in it is replaced. The log has it as it came.
 */
final class ServerReasons {

    static final String SERVER_PROBLEM = ServiceMessages.SERVICE_PROBLEM;
    /** The service's own words for the same (tinkar-service, {@code TinkarServiceImpl.SERVER_PROBLEM}). */
    private static final String SENT_FOR_A_PROBLEM = "There was a problem on the server.";

    private static final Pattern INTERNAL = Pattern.compile(
            "(?:^|[^\\w/])~?/[^\\s/]+/"                             // /data/lucene/..., file:///data/...
            + "|//"
            + "|\\b[A-Za-z]:[\\\\/]|\\\\\\\\"                      // C:\\data, \\\\host\\share
            + "|\\w(?:Exception|Error)\\b"
            + "|\\b[a-z]\\w*(?:\\.\\w+){2,}"                         // org.apache.lucene.index
            + "|\\R\\s*at ");

    private ServerReasons() {
    }

    /**
     * @param reason what the server gave; may be null or blank
     * @return the same, or a plain sentence in its place
     */
    static String forUser(String reason) {
        return reason == null || reason.isBlank() || reason.strip().equals(SENT_FOR_A_PROBLEM)
                || INTERNAL.matcher(reason).find() ? SERVER_PROBLEM : reason.strip();
    }

    /** Whether trying again may help: the service had a problem, rather than an objection it would repeat. */
    static boolean mayPass(String reasonForUser) {
        return SERVER_PROBLEM.equals(reasonForUser);
    }

    /**
     * @param failure a call the server answered with a failure
     * @return what to tell the user of it
     */
    static String forUser(StatusRuntimeException failure) {
        return forUser(failure.getStatus().getDescription());
    }
}
