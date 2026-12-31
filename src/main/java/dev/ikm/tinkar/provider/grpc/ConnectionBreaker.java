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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.function.BooleanSupplier;

/**
 * A circuit breaker for the one connection to the server.
 *
 * <p>Komet's views read thousands of components each, and while the server is away every one of
 * those reads used to wait, fail and log on its own. After {@value #FAILURES_TO_OPEN} calls in a row
 * that the server did not answer, the breaker opens: background reads fail at once, and a single
 * daemon thread asks the server whether it is back, waiting longer between tries each time. The
 * first answer, to that thread or to any other call, closes it.
 *
 * <p>Only the lack of an answer counts. A server that answers with an error is there, and what it
 * could not do for one component says nothing about the next.
 */
final class ConnectionBreaker {

    private static final Logger LOG = LoggerFactory.getLogger(ConnectionBreaker.class);

    /** Unanswered calls in a row that open the breaker. */
    static final int FAILURES_TO_OPEN = 5;

    private final BooleanSupplier probe;
    private final Runnable onReconnect;
    private final Duration firstWait;
    private final Duration longestWait;

    private int unanswered;
    /** Whether a call found no server since the last answer, so something shown may lack what it asked for. */
    private boolean unreachable;
    private boolean closedForGood;
    private Thread prober;
    /** Written under this object's lock; read without it, since every background read asks. */
    private volatile boolean open;

    /**
     * @param probe       asks the server anything; whether it answered
     * @param onReconnect run when the server answers again after the breaker opened, or after any
     *                    call that could not reach it
     * @param firstWait   how long after opening the server is first asked
     * @param longestWait the wait doubles after each unanswered probe, up to this
     */
    ConnectionBreaker(BooleanSupplier probe, Runnable onReconnect, Duration firstWait, Duration longestWait) {
        this.probe = probe;
        this.onReconnect = onReconnect;
        this.firstWait = firstWait;
        this.longestWait = longestWait;
    }

    /** Whether the server is taken to be away, so a background read should not be tried. */
    boolean isOpen() {
        return open;
    }

    /** Records that the server answered a call, whatever the answer. */
    void answered() {
        boolean wasOpen;
        synchronized (this) {
            unanswered = 0;
            if (!open && !unreachable) {
                return;
            }
            wasOpen = open;
            open = false;
            unreachable = false;
            if (prober != null && prober != Thread.currentThread()) {
                prober.interrupt();
            }
            prober = null;
        }
        if (wasOpen) {
            LOG.info("The server is answering again");
        }
        onReconnect.run();
    }

    /**
     * Records that a call got no answer from the server.
     *
     * @param couldNotReach whether the server could not be reached, rather than being slow. One read
     *                      that is always slow must not count as an outage that ends each time
     *                      another call is answered.
     */
    synchronized void unanswered(boolean couldNotReach) {
        unreachable |= couldNotReach;
        if (open || closedForGood || ++unanswered < FAILURES_TO_OPEN) {
            return;
        }
        open = true;
        LOG.warn("The server did not answer {} calls in a row: reads are paused until it answers again", unanswered);
        startAsking();
    }

    /**
     * Has the server asked until it answers, though the breaker may not have opened: the user was told
     * that it is away, so its return must be noticed whether or not Komet calls it again.
     */
    synchronized void watch() {
        if (!closedForGood) {
            unreachable = true;
            startAsking();
        }
    }

    private void startAsking() {
        if (prober != null) {
            return;
        }
        prober = new Thread(this::probeUntilAnswered, "grpc-reconnect-probe");
        prober.setDaemon(true);
        prober.start();
    }

    /** Stops asking, when the client closes. */
    synchronized void close() {
        closedForGood = true;
        if (prober != null) {
            prober.interrupt();
            prober = null;
        }
    }

    private void probeUntilAnswered() {
        Duration wait = firstWait;
        while (true) {
            try {
                Thread.sleep(wait);
            } catch (InterruptedException e) {
                return;
            }
            synchronized (this) {
                if (prober != Thread.currentThread()) {
                    return;
                }
            }
            if (probe.getAsBoolean()) {
                answered();
                return;
            }
            Duration doubled = wait.multipliedBy(2);
            wait = doubled.compareTo(longestWait) > 0 ? longestWait : doubled;
        }
    }
}
