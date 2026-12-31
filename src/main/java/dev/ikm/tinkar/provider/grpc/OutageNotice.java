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

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/**
 * Tells the user, once, that the service is back after an outage they were told of. One that nobody
 * saw, because only reads behind a view failed, ends without a word.
 */
final class OutageNotice {

    /** Whether the user has been told of an outage that has not ended yet. */
    private static final AtomicBoolean TOLD = new AtomicBoolean();
    /** Whether the service came back during what this thread is sending; no value when it sends nothing. */
    private static final ThreadLocal<Boolean> BACK_WHILE_SENDING = new ThreadLocal<>();
    /** Whether there are changes that can be published again. */
    private static volatile BooleanSupplier waiting = () -> false;

    private OutageNotice() {
    }

    static void setWaiting(BooleanSupplier newWaiting) {
        waiting = newWaiting;
    }

    /** The user is being told that the service cannot be reached: has it asked until it answers. */
    static void userTold() {
        TOLD.set(true);
        GrpcSearchClient client = GrpcSearchClient.get();
        if (client != null) {
            client.watchForReturn();
        }
    }

    /** The service answered after an outage. */
    static void reconnected() {
        if (BACK_WHILE_SENDING.get() != null) {
            BACK_WHILE_SENDING.set(true);
        } else {
            tell();
        }
    }

    /**
     * Sends changes. If it is their own sending that finds the service back, the user is told so
     * after it, when it is known whether any changes are still to be published.
     */
    static void whileSending(Runnable sending) {
        if (BACK_WHILE_SENDING.get() != null) {
            sending.run();
            return;
        }
        BACK_WHILE_SENDING.set(false);
        try {
            sending.run();
        } finally {
            boolean back = BACK_WHILE_SENDING.get();
            BACK_WHILE_SENDING.remove();
            if (back) {
                tell();
            }
        }
    }

    private static void tell() {
        if (TOLD.compareAndSet(true, false)) {
            CommitOutcomes.reconnected(waiting.getAsBoolean()
                    ? ServiceMessages.RECONNECTED + ". " + ServiceMessages.PUBLISH_AGAIN
                    : ServiceMessages.RECONNECTED);
        }
    }

    /** Starts a session in which the user has been told nothing. */
    static void newSession() {
        TOLD.set(false);
    }
}
