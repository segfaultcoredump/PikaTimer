/*
 * Copyright (C) 2026 John Garner <segfaultcoredump@gmail.com>
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package org.pikatimer.participant.rsu;

import java.io.IOException;
import java.net.ConnectException;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.concurrent.Semaphore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * All RunSignUp API calls go through here.
 *
 *  - One shared HttpClient with connect and request timeouts so a stalled
 *    connection can't block a sync forever.
 *  - At most 2 requests in flight at once (RSU's documented limit) across
 *    the sync, the setup wizard and the OAuth client, with a small gap
 *    between requests.
 *  - Retries with backoff for rate limiting (429), RSU being temporarily
 *    unavailable, and network problems. A POST is only retried when we know
 *    RSU did not act on it, so an add is never submitted twice.
 */
final class RSUHttp {

    private static final Logger logger = LoggerFactory.getLogger(RSUHttp.class);

    static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(15);
    static final Duration GET_TIMEOUT = Duration.ofSeconds(60);
    static final Duration POST_TIMEOUT = Duration.ofSeconds(120);

    private static final int MAX_CONCURRENT = 2;
    private static final long MIN_GAP_MS = 100;
    private static final int MAX_RETRIES = 3;
    private static final long MAX_RETRY_AFTER_SECONDS = 60;

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(CONNECT_TIMEOUT)
            .followRedirects(HttpClient.Redirect.NORMAL)
            .build();

    private static final Semaphore PERMITS = new Semaphore(MAX_CONCURRENT, true);
    private static final Object GAP_LOCK = new Object();
    private static long lastRequestStart = 0L;

    private RSUHttp() { }

    /**
     * The response (null if RSU never answered) and the RSU error, if any.
     * error is null only for an HTTP 200 without an RSU error in the body.
     */
    record Result(HttpResponse<String> response, RSUError error) {
        boolean ok() {
            return error == null;
        }
        int status() {
            return response == null ? 0 : response.statusCode();
        }
        String body() {
            return response == null ? "" : response.body();
        }
    }

    /**
     * Send the request, retrying where it is safe to. Never throws: a
     * network failure comes back as an RSUError with a status of 0.
     */
    static Result send(HttpRequest request) {
        boolean idempotent = "GET".equals(request.method());
        HttpRequest req = withTimeout(request, idempotent ? GET_TIMEOUT : POST_TIMEOUT);

        int attempt = 0;
        while (true) {
            attempt++;
            Result result;
            long retryAfter = -1;
            boolean safeToRetry;
            try {
                HttpResponse<String> response = sendOnce(req);
                result = new Result(response, RSUError.from(response));
                int status = response.statusCode();
                // 429 and 503 mean RSU did not process the request, so even a
                // POST can be sent again. 502/504 are ambiguous for a POST.
                safeToRetry = status == 429 || status == 503 || (idempotent && (status == 502 || status == 504));
                if (safeToRetry) retryAfter = retryAfterSeconds(response);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return new Result(null, RSUError.network("interrupted"));
            } catch (IOException ex) {
                // A connect failure means the request was never sent. Any other
                // IO problem may have reached RSU, so only a GET is retried.
                // A request that ran into the (long) request timeout is not
                // retried at all so one stalled call can't hold up a sync for
                // several minutes.
                boolean neverSent = ex instanceof ConnectException || ex instanceof HttpConnectTimeoutException;
                boolean timedOut = ex instanceof HttpTimeoutException && !neverSent;
                safeToRetry = neverSent || (idempotent && !timedOut);
                String msg = ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage();
                logger.warn("RSU request {} {} failed: {}", req.method(), stripQuery(req), msg);
                result = new Result(null, RSUError.network(msg));
            }

            if (!safeToRetry || attempt > MAX_RETRIES) {
                if (result.error() != null && result.error().isRetryable() && attempt > 1) {
                    logger.warn("RSU request {} {} still failing after {} attempts: {}", req.method(), stripQuery(req), attempt, result.error());
                }
                return result;
            }

            long delay = retryAfter >= 0 ? retryAfter : (1L << (attempt - 1)); // 1s, 2s, 4s
            logger.info("RSU request {} {} returned {}, retrying in {}s (attempt {} of {})",
                    req.method(), stripQuery(req), result.error(), delay, attempt + 1, MAX_RETRIES + 1);
            try {
                Thread.sleep(delay * 1000);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return result;
            }
        }
    }

    private static HttpResponse<String> sendOnce(HttpRequest req) throws IOException, InterruptedException {
        PERMITS.acquire();
        try {
            synchronized (GAP_LOCK) {
                long wait = lastRequestStart + MIN_GAP_MS - System.currentTimeMillis();
                if (wait > 0) Thread.sleep(wait);
                lastRequestStart = System.currentTimeMillis();
            }
            HttpResponse<String> response = CLIENT.send(req, HttpResponse.BodyHandlers.ofString());
            logger.debug("RSU {} {} -> HTTP {}", req.method(), stripQuery(req), response.statusCode());
            return response;
        } finally {
            PERMITS.release();
        }
    }

    private static HttpRequest withTimeout(HttpRequest request, Duration timeout) {
        if (request.timeout().isPresent()) return request;
        return HttpRequest.newBuilder(request, (name, value) -> true).timeout(timeout).build();
    }

    private static long retryAfterSeconds(HttpResponse<String> response) {
        return response.headers().firstValue("Retry-After").map(v -> {
            try {
                return Math.min(MAX_RETRY_AFTER_SECONDS, Math.max(0L, Long.parseLong(v.trim())));
            } catch (NumberFormatException e) {
                return -1L;
            }
        }).orElse(-1L);
    }

    // Don't log the query string, it can hold keys
    private static String stripQuery(HttpRequest req) {
        String u = req.uri().toString();
        int q = u.indexOf('?');
        return q < 0 ? u : u.substring(0, q);
    }
}
