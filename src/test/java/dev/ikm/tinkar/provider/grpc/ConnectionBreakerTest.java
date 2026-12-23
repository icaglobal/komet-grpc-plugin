package dev.ikm.tinkar.provider.grpc;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** When the breaker opens, how it asks after the server, and what closes it. */
class ConnectionBreakerTest {

    private final AtomicInteger probes = new AtomicInteger();
    private final CountDownLatch reconnected = new CountDownLatch(1);
    private volatile int probesUnanswered = Integer.MAX_VALUE;
    private final ConnectionBreaker breaker = new ConnectionBreaker(
            () -> probes.incrementAndGet() > probesUnanswered, reconnected::countDown,
            Duration.ofMillis(10), Duration.ofMillis(40));

    @AfterEach
    void stop() {
        breaker.close();
    }

    private void unanswered(int times) {
        for (int i = 0; i < times; i++) {
            breaker.unanswered(false);
        }
    }

    @Test
    void anAnswerInBetween_startsTheCountAgain() {
        unanswered(ConnectionBreaker.FAILURES_TO_OPEN - 1);
        breaker.answered();
        unanswered(ConnectionBreaker.FAILURES_TO_OPEN - 1);
        assertFalse(breaker.isOpen());

        breaker.unanswered(false);
        assertTrue(breaker.isOpen());
    }

    @Test
    void itAsksUntilTheServerAnswers_thenCloses() throws InterruptedException {
        probesUnanswered = 3;
        unanswered(ConnectionBreaker.FAILURES_TO_OPEN);

        assertTrue(reconnected.await(5, TimeUnit.SECONDS), "told that the server is back");
        assertFalse(breaker.isOpen());
        assertEquals(4, probes.get(), "three unanswered, then the one that was");
    }

    @Test
    void anyOtherAnsweredCall_closesItToo() {
        unanswered(ConnectionBreaker.FAILURES_TO_OPEN);
        breaker.answered();

        assertFalse(breaker.isOpen());
        assertEquals(0, reconnected.getCount(), "told that the server is back");
    }

    @Test
    void aServerThatCouldNotBeReachedOnce_isReportedBack_butASlowAnswerIsNot() {
        breaker.unanswered(false);
        breaker.answered();
        assertEquals(1, reconnected.getCount(), "slow, not away");

        breaker.unanswered(true);
        breaker.answered();
        assertEquals(0, reconnected.getCount(), "told that the server is back");
    }

    @Test
    void onceTheClientIsClosed_itNeverOpens() {
        breaker.close();
        unanswered(ConnectionBreaker.FAILURES_TO_OPEN);
        assertFalse(breaker.isOpen());
    }
}
